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
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
)

// The failsafe (docs/design/replication-research.md, section 6,
// "Fencing"): a primary whose sidecar can't renew the Lease keeps serving
// only while every replica's sidecar confirms, over the pod network.
// Confirming is a promise: a replica that did refuses to be promoted for
// PromotionHold.
const (
	// PromotionHold is fencing's W: how long after its last confirmation a
	// replica refuses to be promoted. It equals the liveness window
	// (6 x 10s), and outlasts LeaseDuration plus the server's stop.
	PromotionHold = 60 * time.Second
	// ConfirmTimeout bounds a round of confirmations.
	ConfirmTimeout = 3 * time.Second

	// FailsafePort is the port a replica's sidecar confirms on.
	FailsafePort = 3055
	// FailsafeDir is where the instance's failsafe Secret is mounted:
	// FailsafeKeyFile, the key both sides sign with, and
	// FailsafePeersFile, one "<member> <host:port>" line per replica.
	FailsafeDir       = "/etc/kubebird-fence"
	FailsafeKeyFile   = "key"
	FailsafePeersFile = "peers"
	// MinKeyBytes is the shortest key either side accepts.
	MinKeyBytes = 32

	confirmPath      = "/confirm"
	signatureHeader  = "X-Kubebird-Signature"
	maxMessageBytes  = 4096
	requestSignature = "kubebird-fence request v1\n"
	answerSignature  = "kubebird-fence answer v1\n"
)

// confirmRequest asks a replica to confirm. Boot, drawn at random when
// the sidecar starts, and Counter, growing with each request, make every
// one different, so none can be replayed.
type confirmRequest struct {
	Sender  string `json:"sender"`
	Target  string `json:"target"`
	Boot    string `json:"boot"`
	Counter uint64 `json:"counter"`
}

// confirmAnswer confirms the request signed with Request, so it can't
// answer another one, or for another replica.
type confirmAnswer struct {
	Request string `json:"request"`
	Member  string `json:"member"`
	PodUID  string `json:"podUID"`
}

// sign returns body's signature with key. kind keeps a request from
// passing for an answer.
func sign(key []byte, kind string, body []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(kind))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func signedBy(key []byte, kind string, body []byte, signature string) bool {
	return hmac.Equal([]byte(sign(key, kind, body)), []byte(signature))
}

// readKey reads the key at each use, since the Secret can be rotated.
func readKey(dir string) ([]byte, error) {
	key, err := os.ReadFile(filepath.Join(dir, FailsafeKeyFile))
	if err != nil {
		return nil, fmt.Errorf("failed to read the failsafe key: %w", err)
	}
	if len(key) < MinKeyBytes {
		return nil, fmt.Errorf("the failsafe key is %d bytes long, want at least %d", len(key), MinKeyBytes)
	}
	return key, nil
}

// peer is a replica that must confirm.
type peer struct{ member, address string }

// readPeers reads the replicas to ask, at each round, since they change.
func readPeers(dir string) ([]peer, error) {
	content, err := os.ReadFile(filepath.Join(dir, FailsafePeersFile))
	if err != nil {
		return nil, fmt.Errorf("failed to read the replicas: %w", err)
	}
	var peers []peer
	for line := range strings.Lines(string(content)) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) != 2 {
			return nil, fmt.Errorf("invalid replica %q", strings.TrimSpace(line))
		}
		peers = append(peers, peer{member: fields[0], address: fields[1]})
	}
	return peers, nil
}

// Confirmer is the primary's side of the failsafe.
type Confirmer struct {
	dir    string
	member string
	boot   string
	client *http.Client

	mu      sync.Mutex
	counter uint64
}

// NewConfirmer returns the Confirmer of member, with the key and the
// replicas read from dir.
func NewConfirmer(dir, member string) (*Confirmer, error) {
	boot := make([]byte, 16)
	if _, err := rand.Read(boot); err != nil {
		return nil, fmt.Errorf("failed to draw a boot ID: %w", err)
	}
	return &Confirmer{dir: dir, member: member, boot: hex.EncodeToString(boot), client: &http.Client{
		// Every round resolves and connects again: a replica that can't
		// be found, or reached, doesn't confirm.
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// Confirm asks every replica at once, and fails unless each confirms
// within ConfirmTimeout. Without any replica nobody can vouch for the
// primary, so that fails too.
func (c *Confirmer) Confirm(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, ConfirmTimeout)
	defer cancel()
	key, err := readKey(c.dir)
	if err != nil {
		return err
	}
	peers, err := readPeers(c.dir)
	if err != nil {
		return err
	}
	if len(peers) == 0 {
		return errors.New("there is no replica to confirm")
	}
	errs := make([]error, len(peers))
	var wg sync.WaitGroup
	for i, p := range peers {
		wg.Go(func() {
			if err := c.ask(ctx, key, p); err != nil {
				errs[i] = fmt.Errorf("replica %s didn't confirm: %w", p.member, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (c *Confirmer) ask(ctx context.Context, key []byte, p peer) error {
	c.mu.Lock()
	c.counter++
	request := confirmRequest{Sender: c.member, Target: p.member, Boot: c.boot, Counter: c.counter}
	c.mu.Unlock()
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	signature := sign(key, requestSignature, body)
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+p.address+confirmPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpRequest.Header.Set(signatureHeader, signature)
	response, err := c.client.Do(httpRequest)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	content, err := io.ReadAll(io.LimitReader(response.Body, maxMessageBytes))
	if err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("it answered %s", response.Status)
	}
	if !signedBy(key, answerSignature, content, response.Header.Get(signatureHeader)) {
		return errors.New("its answer isn't signed with the instance's key")
	}
	var answer confirmAnswer
	if err := json.Unmarshal(content, &answer); err != nil {
		return fmt.Errorf("failed to parse its answer: %w", err)
	}
	if answer.Request != signature || answer.Member != p.member {
		return fmt.Errorf("it answered another request, as %s", answer.Member)
	}
	return nil
}

// Answerer is a replica's side of the failsafe: it confirms every genuine
// request made to it, remembering when.
type Answerer struct {
	dir    string
	member string
	podUID string
	log    logr.Logger
	uptime func() (time.Duration, error)

	mu       sync.Mutex
	counters map[string]uint64
	last     time.Duration
}

// NewAnswerer returns the Answerer of member. What an earlier process
// confirmed is unknown, so it counts as having just confirmed.
func NewAnswerer(dir, member, podUID string, log logr.Logger) (*Answerer, error) {
	return newAnswerer(dir, member, podUID, log, Uptime)
}

func newAnswerer(dir, member, podUID string, log logr.Logger, uptime func() (time.Duration, error)) (*Answerer, error) {
	started, err := uptime()
	if err != nil {
		return nil, err
	}
	return &Answerer{dir: dir, member: member, podUID: podUID, log: log, uptime: uptime,
		counters: map[string]uint64{}, last: started}, nil
}

// PromotableIn returns how long this replica must still refuse to be
// promoted: 0 once PromotionHold has gone by since it last confirmed.
func (a *Answerer) PromotableIn() (time.Duration, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now, err := a.uptime()
	if err != nil {
		return 0, err
	}
	return max(0, a.last+PromotionHold-now), nil
}

// Handler serves the confirmations.
func (a *Answerer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+confirmPath, a.confirm)
	return mux
}

func (a *Answerer) confirm(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxMessageBytes))
	if err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	key, err := readKey(a.dir)
	if err != nil {
		a.log.Error(err, "Failed to confirm")
		http.Error(w, "no key", http.StatusInternalServerError)
		return
	}
	signature := r.Header.Get(signatureHeader)
	var request confirmRequest
	if !signedBy(key, requestSignature, body, signature) || json.Unmarshal(body, &request) != nil || request.Target != a.member {
		http.Error(w, "not a request to this member", http.StatusForbidden)
		return
	}
	if err := a.record(request); err != nil {
		a.log.Info("Refused to confirm", "sender", request.Sender, "reason", err.Error())
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	content, err := json.Marshal(confirmAnswer{Request: signature, Member: a.member, PodUID: a.podUID})
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set(signatureHeader, sign(key, answerSignature, content))
	_, _ = w.Write(content)
}

// record notes the promise before it's sent, refusing a replayed request.
func (a *Answerer) record(request confirmRequest) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if request.Counter <= a.counters[request.Boot] {
		return errors.New("the request was already used")
	}
	now, err := a.uptime()
	if err != nil {
		return err
	}
	a.counters[request.Boot] = request.Counter
	a.last = now
	return nil
}
