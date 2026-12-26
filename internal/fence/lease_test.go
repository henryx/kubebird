/*
Copyright 2026 Enrico Bianchi.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package fence

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

const (
	testLease     = "test-primary"
	testMember    = "test-0"
	testNamespace = "default"
	testUptime    = 1000*time.Second + 900*time.Millisecond
)

// newTestRenewer returns a Renewer for testMember on a Lease held by
// holder ("" for no Lease), its uptime fixed at testUptime.
func newTestRenewer(t *testing.T, holder string) (*Renewer, *fake.Clientset) {
	t.Helper()
	client := fake.NewClientset()
	if holder != "" {
		client = fake.NewClientset(&coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: testLease, Namespace: testNamespace},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder)},
		})
	}
	permit, err := NewPermit(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	return &Renewer{
		Leases: client.CoordinationV1().Leases(testNamespace),
		Name:   testLease, Member: testMember, Permit: permit, Log: logr.Discard(),
		uptime: func() (time.Duration, error) { return testUptime, nil },
	}, client
}

func readPermit(t *testing.T, r *Renewer) string {
	t.Helper()
	content, err := os.ReadFile(r.Permit.path)
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	id, until, _ := strings.Cut(strings.TrimSpace(string(content)), " ")
	if id != r.Permit.bootID || id == "" {
		t.Errorf("permit's boot ID = %q, want %q", id, r.Permit.bootID)
	}
	return until
}

func setHolder(t *testing.T, client *fake.Clientset, holder string) {
	t.Helper()
	leases := client.CoordinationV1().Leases(testNamespace)
	lease, err := leases.Get(context.Background(), testLease, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	lease.Spec.HolderIdentity = ptr.To(holder)
	if _, err := leases.Update(context.Background(), lease, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func conflict(clienttesting.Action) (bool, runtime.Object, error) {
	return true, nil, apierrors.NewConflict(coordinationv1.Resource("leases"), testLease, errors.New("changed"))
}

// TestRenew checks a renewal grants the permit for LeaseDuration from
// before it was sent, and changes the Lease every time, as the operator
// tells a live primary by the Lease changing.
func TestRenew(t *testing.T) {
	r, client := newTestRenewer(t, testMember)
	var last time.Time
	for i := range 2 {
		r.step(context.Background())
		if got := readPermit(t, r); got != "1030" {
			t.Fatalf("permit = %q, want 1030", got)
		}
		lease, err := client.CoordinationV1().Leases(testNamespace).Get(context.Background(), testLease, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if lease.Spec.RenewTime == nil || !lease.Spec.RenewTime.After(last) || *lease.Spec.LeaseDurationSeconds != 30 {
			t.Fatalf("renewal %d: Lease = %+v, want a newer renewTime than %v", i, lease.Spec, last)
		}
		last = lease.Spec.RenewTime.Time
		time.Sleep(time.Millisecond)
	}
}

// TestRenewUsesUptimeFromBeforeTheUpdate checks a slow update doesn't
// lengthen the permit.
func TestRenewUsesUptimeFromBeforeTheUpdate(t *testing.T) {
	r, client := newTestRenewer(t, testMember)
	now := testUptime
	r.uptime = func() (time.Duration, error) { return now, nil }
	client.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		now += 3 * time.Second
		return false, nil, nil
	})
	r.step(context.Background())
	if got := readPermit(t, r); got != "1030" {
		t.Errorf("permit = %q, want 1030", got)
	}
}

// TestRenewNotHolder checks the sidecar revokes the permit, and never
// takes or creates the Lease, when it isn't the holder.
func TestRenewNotHolder(t *testing.T) {
	for _, holder := range []string{"test-1", ""} {
		r, client := newTestRenewer(t, holder)
		if err := r.Permit.Grant(testUptime + LeaseDuration); err != nil {
			t.Fatal(err)
		}
		r.step(context.Background())
		if got := readPermit(t, r); got != "0" {
			t.Errorf("holder %q: permit = %q, want it revoked", holder, got)
		}
		for _, action := range client.Actions() {
			if action.GetVerb() != "get" {
				t.Errorf("holder %q: unexpected %s", holder, action.GetVerb())
			}
		}
	}
}

// TestRenewLosesAndRegainsLease checks a holder moved between renewals is
// noticed at the next one, through the conflict its update gets, and that
// holding the Lease again grants the permit again.
func TestRenewLosesAndRegainsLease(t *testing.T) {
	r, client := newTestRenewer(t, testMember)
	r.step(context.Background())
	setHolder(t, client, "test-1")
	// The fake clientset doesn't check resourceVersion.
	conflicts := 0
	client.PrependReactor("update", "leases", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if conflicts == 0 {
			conflicts++
			return conflict(a)
		}
		return false, nil, nil
	})
	r.step(context.Background())
	if got := readPermit(t, r); got != "0" || conflicts != 1 {
		t.Fatalf("after losing the Lease: permit = %q (%d conflicts), want it revoked", got, conflicts)
	}
	setHolder(t, client, testMember)
	r.step(context.Background())
	if got := readPermit(t, r); got != "1030" {
		t.Errorf("after regaining the Lease: permit = %q, want 1030", got)
	}
}

// TestRenewFailureLeavesPermit checks a failed renewal neither extends nor
// revokes the permit, which then expires by itself, and that renewals
// work again afterwards.
func TestRenewFailureLeavesPermit(t *testing.T) {
	r, client := newTestRenewer(t, testMember)
	r.step(context.Background())
	failing := true
	client.PrependReactor("*", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		return failing, nil, fmt.Errorf("connection timed out")
	})
	r.uptime = func() (time.Duration, error) { return testUptime + 20*time.Second, nil }
	for range 2 {
		r.step(context.Background())
		if got := readPermit(t, r); got != "1030" {
			t.Fatalf("permit after a failure = %q, want 1030, unchanged", got)
		}
	}
	failing = false
	r.step(context.Background())
	if got := readPermit(t, r); got != "1050" {
		t.Errorf("permit once renewed = %q, want 1050", got)
	}
}

// TestTimings checks fencing's windows: several renewals are tried before
// a permit expires, and a fenced server is gone within W (60s, the
// liveness window).
func TestTimings(t *testing.T) {
	if RequestTimeout >= RenewPeriod || 3*RenewPeriod > LeaseDuration {
		t.Errorf("renewals every %s (timeout %s) are too slow for a %s lease", RenewPeriod, RequestTimeout, LeaseDuration)
	}
	if stopped := LeaseDuration + ServerStopTimeout + 2*time.Second; stopped >= PromotionHold {
		t.Errorf("a fenced server may take %s to be gone, want less than the %s replicas refuse promotion for", stopped, PromotionHold)
	}
	if round := RequestTimeout + ConfirmTimeout; 3*round > LeaseDuration {
		t.Errorf("a failed renewal and a round of confirmations take up to %s, too long to try three within %s", round, LeaseDuration)
	}
}
