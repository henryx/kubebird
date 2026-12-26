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
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

// TestHeartbeat checks the member's own Lease is renewed every time, over
// a conflict too, never created, and that a failure is logged once.
func TestHeartbeat(t *testing.T) {
	ctx := context.Background()
	client := fake.NewClientset(&coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: testMember, Namespace: testNamespace}})
	leases := client.CoordinationV1().Leases(testNamespace)
	logged := 0
	h := &Heartbeat{Leases: leases, Member: testMember, Log: funcr.New(func(string, string) { logged++ }, funcr.Options{})}
	renewed := func() time.Time {
		t.Helper()
		lease, err := leases.Get(ctx, testMember, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if lease.Spec.RenewTime == nil {
			return time.Time{}
		}
		return lease.Spec.RenewTime.Time
	}

	h.step(ctx)
	first := renewed()
	if first.IsZero() {
		t.Fatal("the Lease wasn't renewed")
	}
	conflicts := 1
	client.PrependReactor("update", "leases", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if conflicts == 0 {
			return false, nil, nil
		}
		conflicts--
		return conflict(a)
	})
	time.Sleep(time.Millisecond)
	h.step(ctx)
	if !renewed().After(first) {
		t.Error("the Lease wasn't renewed after a conflict")
	}
	if logged != 0 {
		t.Errorf("%d messages logged while renewing", logged)
	}

	down := true
	client.PrependReactor("*", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		return down, nil, errors.New("connection refused")
	})
	h.step(ctx)
	h.step(ctx)
	if logged != 1 {
		t.Errorf("%d messages logged over two failures, want 1", logged)
	}
	down = false
	h.step(ctx)
	if logged != 2 {
		t.Errorf("%d messages logged once back, want 2", logged)
	}

	if err := leases.Delete(ctx, testMember, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	h.Log = logr.Discard()
	h.step(ctx)
	if _, err := leases.Get(ctx, testMember, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("Lease after its deletion = %v, want it left to the operator", err)
	}
}
