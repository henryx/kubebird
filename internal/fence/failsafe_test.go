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
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const (
	testReplicaA = "test-1"
	testReplicaB = "test-2"
	testKey      = "0123456789abcdef0123456789abcdef"
)

// testReplica is a replica's sidecar: its Answerer behind a server that
// tamper, if set, stands in front of.
type testReplica struct {
	*Answerer
	now    time.Duration
	server *httptest.Server
	tamper func(http.ResponseWriter, *http.Request, http.Handler)
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func newTestReplica(t *testing.T, member, key string) *testReplica {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, FailsafeKeyFile), key)
	replica := &testReplica{now: testUptime}
	answerer, err := newAnswerer(dir, member, "uid-"+member, logr.Discard(), func() (time.Duration, error) { return replica.now, nil })
	if err != nil {
		t.Fatal(err)
	}
	replica.Answerer = answerer
	replica.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if replica.tamper != nil {
			replica.tamper(w, r, answerer.Handler())
			return
		}
		answerer.Handler().ServeHTTP(w, r)
	}))
	t.Cleanup(replica.server.Close)
	return replica
}

// newTestConfirmer returns testMember's Confirmer on the given replicas.
func newTestConfirmer(t *testing.T, replicas ...*testReplica) *Confirmer {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, FailsafeKeyFile), testKey)
	var peers strings.Builder
	for _, r := range replicas {
		peers.WriteString(r.member + " " + strings.TrimPrefix(r.server.URL, "http://") + "\n")
	}
	writeFile(t, filepath.Join(dir, FailsafePeersFile), peers.String())
	confirmer, err := NewConfirmer(dir, testMember)
	if err != nil {
		t.Fatal(err)
	}
	return confirmer
}

// TestConfirmNeedsEveryReplica checks a round succeeds only with every
// replica's confirmation, again and again, and names the one missing.
func TestConfirmNeedsEveryReplica(t *testing.T) {
	a, b := newTestReplica(t, testReplicaA, testKey), newTestReplica(t, testReplicaB, testKey)
	confirmer := newTestConfirmer(t, a, b)
	for range 3 {
		if err := confirmer.Confirm(context.Background()); err != nil {
			t.Fatalf("with every replica up: %v", err)
		}
	}
	b.server.Close()
	err := confirmer.Confirm(context.Background())
	if err == nil || !strings.Contains(err.Error(), testReplicaB) || strings.Contains(err.Error(), testReplicaA) {
		t.Errorf("with %s down: %v, want it named alone", testReplicaB, err)
	}
	if err := newTestConfirmer(t).Confirm(context.Background()); err == nil {
		t.Error("confirmed without any replica")
	}

	// A name that doesn't resolve, and a damaged list.
	for _, peers := range []string{testReplicaA + " no-such-host.invalid:3055\n", testReplicaA + "\n"} {
		writeFile(t, filepath.Join(confirmer.dir, FailsafePeersFile), peers)
		if err := confirmer.Confirm(context.Background()); err == nil {
			t.Errorf("confirmed with replicas %q", peers)
		}
	}
}

// TestConfirmTimesOut checks a replica that hangs doesn't hold the round
// past ConfirmTimeout.
func TestConfirmTimesOut(t *testing.T) {
	t.Parallel()
	a := newTestReplica(t, testReplicaA, testKey)
	release := make(chan struct{})
	a.tamper = func(http.ResponseWriter, *http.Request, http.Handler) { <-release }
	defer close(release)
	start := time.Now()
	if err := newTestConfirmer(t, a).Confirm(context.Background()); err == nil {
		t.Error("confirmed by a replica that hangs")
	}
	if took := time.Since(start); took > ConfirmTimeout+time.Second {
		t.Errorf("the round took %s, want at most %s", took, ConfirmTimeout)
	}
}

// TestConfirmRefusesForgedAnswers checks the primary only believes the
// asked replica's own answer to this very request.
func TestConfirmRefusesForgedAnswers(t *testing.T) {
	var recorded *httptest.ResponseRecorder
	copyTo := func(w http.ResponseWriter, r *httptest.ResponseRecorder) {
		w.Header().Set(signatureHeader, r.Header().Get(signatureHeader))
		w.WriteHeader(r.Code)
		_, _ = w.Write(r.Body.Bytes())
	}
	for name, tamper := range map[string]func(http.ResponseWriter, *http.Request, http.Handler){
		"unsigned": func(w http.ResponseWriter, r *http.Request, h http.Handler) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)
			rec.Header().Del(signatureHeader)
			copyTo(w, rec)
		},
		"changed": func(w http.ResponseWriter, r *http.Request, h http.Handler) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)
			rec.Body = bytes.NewBufferString(strings.Replace(rec.Body.String(), "uid-", "UID-", 1))
			copyTo(w, rec)
		},
		"the request sent back": func(w http.ResponseWriter, r *http.Request, _ http.Handler) {
			body, _ := io.ReadAll(r.Body)
			w.Header().Set(signatureHeader, r.Header.Get(signatureHeader))
			_, _ = w.Write(body)
		},
		"signed as another replica": func(w http.ResponseWriter, r *http.Request, _ http.Handler) {
			body := []byte(`{"request":"` + r.Header.Get(signatureHeader) + `","member":"` + testReplicaB + `"}`)
			w.Header().Set(signatureHeader, sign([]byte(testKey), answerSignature, body))
			_, _ = w.Write(body)
		},
		"an earlier answer": func(w http.ResponseWriter, r *http.Request, h http.Handler) {
			if recorded == nil {
				recorded = httptest.NewRecorder()
				h.ServeHTTP(recorded, r)
			}
			copyTo(w, recorded)
		},
	} {
		a := newTestReplica(t, testReplicaA, testKey)
		confirmer := newTestConfirmer(t, a)
		if name == "an earlier answer" {
			a.tamper = tamper
			if err := confirmer.Confirm(context.Background()); err != nil {
				t.Fatalf("the genuine answer: %v", err)
			}
		}
		a.tamper = tamper
		if err := confirmer.Confirm(context.Background()); err == nil {
			t.Errorf("%s: confirmed", name)
		}
	}

	// Another replica, holding the same key, behind the asked one's name.
	b := newTestReplica(t, testReplicaB, testKey)
	b.tamper = func(w http.ResponseWriter, r *http.Request, h http.Handler) {
		body, _ := io.ReadAll(r.Body)
		body = bytes.Replace(body, []byte(testReplicaA), []byte(testReplicaB), 1)
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.Header.Set(signatureHeader, sign([]byte(testKey), requestSignature, body))
		h.ServeHTTP(w, r)
	}
	confirmer := newTestConfirmer(t, b)
	writeFile(t, filepath.Join(confirmer.dir, FailsafePeersFile), testReplicaA+" "+strings.TrimPrefix(b.server.URL, "http://"))
	if err := confirmer.Confirm(context.Background()); err == nil {
		t.Error("confirmed by another replica")
	}
}

// TestAnswererRefusesForgedRequests checks a replica only promises
// anything to a genuine, new request made to it.
func TestAnswererRefusesForgedRequests(t *testing.T) {
	a := newTestReplica(t, testReplicaA, testKey)
	var body []byte
	var signature string
	a.tamper = func(w http.ResponseWriter, r *http.Request, h http.Handler) {
		body, _ = io.ReadAll(r.Body)
		signature = r.Header.Get(signatureHeader)
		r.Body = io.NopCloser(bytes.NewReader(body))
		h.ServeHTTP(w, r)
	}
	if err := newTestConfirmer(t, a).Confirm(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.tamper = nil
	a.now += PromotionHold

	otherTarget := bytes.Replace(body, []byte(testReplicaA), []byte(testReplicaB), 1)
	newer := bytes.Replace(body, []byte(`"counter":1`), []byte(`"counter":2`), 1)
	if bytes.Equal(newer, body) || bytes.Equal(otherTarget, body) {
		t.Fatalf("unexpected request %s", body)
	}
	for _, c := range []struct {
		name, signature string
		body            []byte
		status          int
	}{
		{"replayed", signature, body, http.StatusConflict},
		{"changed", signature, newer, http.StatusForbidden},
		{"unsigned", "", newer, http.StatusForbidden},
		{"signed with another key", sign([]byte(strings.ToUpper(testKey)), requestSignature, newer), newer, http.StatusForbidden},
		{"signed as an answer", sign([]byte(testKey), answerSignature, newer), newer, http.StatusForbidden},
		{"to another member", sign([]byte(testKey), requestSignature, otherTarget), otherTarget, http.StatusForbidden},
		{"oversized", signature, bytes.Repeat([]byte("x"), maxMessageBytes+1), http.StatusBadRequest},
	} {
		request, err := http.NewRequest(http.MethodPost, a.server.URL+confirmPath, bytes.NewReader(c.body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set(signatureHeader, c.signature)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != c.status {
			t.Errorf("%s: status %d, want %d", c.name, response.StatusCode, c.status)
		}
		if wait, err := a.PromotableIn(); err != nil || wait != 0 {
			t.Errorf("%s: holds off a promotion for %s (%v)", c.name, wait, err)
		}
	}

	// The primary's sidecar restarted: a new boot, counting from 1 again.
	if err := newTestConfirmer(t, a).Confirm(context.Background()); err != nil {
		t.Errorf("after the primary's sidecar restarted: %v", err)
	}
}

// TestConfirmNeedsAKey checks neither side goes on with a missing, short
// or different key.
func TestConfirmNeedsAKey(t *testing.T) {
	a := newTestReplica(t, testReplicaA, testKey)
	for name, key := range map[string]string{"different": strings.ToUpper(testKey), "short": "short", "empty": ""} {
		confirmer := newTestConfirmer(t, a)
		writeFile(t, filepath.Join(confirmer.dir, FailsafeKeyFile), key)
		if err := confirmer.Confirm(context.Background()); err == nil {
			t.Errorf("confirmed with a %s key", name)
		}
	}
	// The same short key on both sides.
	short := newTestReplica(t, testReplicaB, "short")
	confirmer := newTestConfirmer(t, short)
	writeFile(t, filepath.Join(confirmer.dir, FailsafeKeyFile), "short")
	if err := confirmer.Confirm(context.Background()); err == nil {
		t.Error("confirmed with a short key on both sides")
	}
}

// TestPromotableIn checks the promise: PromotionHold from the last
// confirmation, and from the sidecar's start.
func TestPromotableIn(t *testing.T) {
	a := newTestReplica(t, testReplicaA, testKey)
	want := func(when string, d time.Duration) {
		t.Helper()
		if got, err := a.PromotableIn(); err != nil || got != d {
			t.Errorf("%s: promotable in %s (%v), want %s", when, got, err, d)
		}
	}
	want("just started", PromotionHold)
	a.now += PromotionHold + time.Second
	want("later", 0)
	if err := newTestConfirmer(t, a).Confirm(context.Background()); err != nil {
		t.Fatal(err)
	}
	want("just confirmed", PromotionHold)
	a.now += 20 * time.Second
	want("20s after", 40*time.Second)
}

// TestRenewerFailsafe checks the permit is extended by the failsafe only
// when the Lease can't be renewed, from before the replicas were asked,
// and never when another member holds it.
func TestRenewerFailsafe(t *testing.T) {
	r, client := newTestRenewer(t, testMember)
	asked := 0
	var refuse error
	now := testUptime
	r.uptime = func() (time.Duration, error) { return now, nil }
	r.Failsafe = func(context.Context) error {
		asked++
		now += 2 * time.Second // The round takes a while.
		return refuse
	}
	step := func(when, permit string, rounds int) {
		t.Helper()
		r.step(context.Background())
		if got := readPermit(t, r); got != permit || asked != rounds {
			t.Errorf("%s: permit %q after %d rounds, want %q after %d", when, got, asked, permit, rounds)
		}
	}
	step("the Lease renewed", "1030", 0)

	unreachable := true
	client.PrependReactor("*", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		return unreachable, nil, errors.New("connection timed out")
	})
	now = testUptime + 20*time.Second
	step("every replica confirming", "1050", 1)
	refuse = errors.New("replica down")
	step("a replica down", "1050", 2)
	refuse = nil
	now = testUptime + 40*time.Second
	step("it's back", "1070", 3)

	unreachable = false
	setHolder(t, client, testReplicaA)
	step("the Lease lost", "0", 3)
}
