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

package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
)

// TestSecretCommand runs secretCommand's rendered command under sh, with a
// stub program on PATH that prints each argument on its own line followed
// by its own stdin, the same way the exec into the pod runs it.
func TestSecretCommand(t *testing.T) {
	bin := t.TempDir()
	stub := "#!/bin/sh\nfor a in \"$@\"; do printf '[%s]\\n' \"$a\"; done\necho ---\ncat\n"
	if err := os.WriteFile(filepath.Join(bin, "stub"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}

	sysdba := `p4ss w'ord"$HOME` + "`id`\\"
	user := "-sec_password"
	plain := "it's a $PATH"
	script := "CREATE DATABASE 'x';\nQUIT;\n"

	command, secrets, err := secretCommand("stub", "-user", "SYSDBA", "-password", secret(sysdba), plain, user, secret(""), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, arg := range command {
		if strings.Contains(arg, "p4ss") {
			t.Fatalf("command %q carries a secret", command)
		}
	}

	cmd := exec.Command(command[0], command[1:]...)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
	cmd.Stdin = strings.NewReader(secrets + script)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("command failed: %v\n%s", err, out)
	}

	want := "[-user]\n[SYSDBA]\n[-password]\n[" + sysdba + "]\n[" + plain + "]\n[" + user + "]\n[]\n[]\n---\n" + script
	if string(out) != want {
		t.Fatalf("got:\n%s\nwant:\n%s", out, want)
	}
}

func TestSecretCommandWithoutSecrets(t *testing.T) {
	command, secrets, err := secretCommand("test", "-f", "/a b")
	if err != nil {
		t.Fatal(err)
	}
	if secrets != "" {
		t.Fatalf("got stdin prefix %q, want none", secrets)
	}
	if err := exec.Command(command[0], command[1:]...).Run(); err == nil {
		t.Fatal("test -f on a missing file succeeded")
	}
}

func TestSecretCommandRejectsLineBreaks(t *testing.T) {
	for _, password := range []string{"a\nb", "a\r"} {
		if _, _, err := secretCommand("isql", secret(password)); err == nil {
			t.Fatalf("password %q accepted", password)
		}
	}
	if _, _, err := secretCommand("isql", 42); err == nil {
		t.Fatal("non-string argument accepted")
	}
}

func TestServiceManagerCommandKeepsPasswordSecret(t *testing.T) {
	args := serviceManagerCommand("pw", actionAddUser, flagSecPassword, secret("userpw"))
	if !slices.Contains(args, any(secret("pw"))) || !slices.Contains(args, any(secret("userpw"))) {
		t.Fatalf("passwords not passed as secrets: %v", args)
	}
	if slices.Contains(args, any("pw")) {
		t.Fatalf("SYSDBA password passed as a plain argument: %v", args)
	}
}

// Pods and containers of the exec relay tests.
const (
	relayContainer      = "replica-seed"
	relaySourcePod      = "test-0"
	relayDestinationPod = "test-replica-0"
	relaySourceKey      = relaySourcePod + "/" + relayContainer
	relayDestinationKey = relayDestinationPod + "/" + relayContainer
	testCat             = "cat"
)

// queryFlag reports whether an exec request's query sets a boolean flag.
func queryFlag(q url.Values, name string) bool {
	v, _ := strconv.ParseBool(q.Get(name))
	return v
}

// fakeExecutor runs a pod exec in-process: run gets the exec request's
// query (container, command, stdin flag) and the streams.
type fakeExecutor struct {
	query url.Values
	run   func(ctx context.Context, query url.Values, opts remotecommand.StreamOptions) error
}

func (f fakeExecutor) Stream(opts remotecommand.StreamOptions) error {
	return f.run(context.Background(), f.query, opts)
}

func (f fakeExecutor) StreamWithContext(ctx context.Context, opts remotecommand.StreamOptions) error {
	return f.run(ctx, f.query, opts)
}

type fakeExecHandler func(ctx context.Context, query url.Values, opts remotecommand.StreamOptions) error

// fakeExecReconciler returns a reconciler whose execs run handlers, keyed
// by "<pod>/<container>", recording each request's query. Its ClientSet
// points at a host nothing listens on: only the request URL is built from
// it.
func fakeExecReconciler(t *testing.T, handlers map[string]fakeExecHandler) (*InstanceReconciler, *sync.Map) {
	t.Helper()
	config := &rest.Config{Host: "http://127.0.0.1:1"}
	clientSet, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	queries := &sync.Map{}
	return &InstanceReconciler{
		RestConfig: config,
		ClientSet:  clientSet,
		newExecutor: func(_ *rest.Config, method string, u *url.URL) (remotecommand.Executor, error) {
			if method != http.MethodPost || path.Base(u.Path) != "exec" {
				return nil, fmt.Errorf("unexpected exec request %s %s", method, u)
			}
			key := path.Base(path.Dir(u.Path)) + "/" + u.Query().Get("container")
			handler, ok := handlers[key]
			if !ok {
				return nil, fmt.Errorf("no fake exec handler for %s", key)
			}
			queries.Store(key, u.Query())
			return fakeExecutor{query: u.Query(), run: handler}, nil
		},
	}, queries
}

func storedQuery(t *testing.T, queries *sync.Map, key string) url.Values {
	t.Helper()
	q, ok := queries.Load(key)
	if !ok {
		t.Fatalf("no exec request for %s", key)
	}
	return q.(url.Values)
}

func TestExecStream(t *testing.T) {
	r, queries := fakeExecReconciler(t, map[string]fakeExecHandler{
		"test-0/firebird": func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
			_, err := io.Copy(opts.Stdout, opts.Stdin)
			return err
		},
		relaySourceKey: func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
			if opts.Stdin != nil {
				return errors.New("got a stdin stream")
			}
			_, err := io.WriteString(opts.Stdout, "from the init container")
			return err
		},
		"test-0/noisy": func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
			for range 1000 {
				if _, err := opts.Stderr.Write(bytes.Repeat([]byte("e"), 1024)); err != nil {
					return err
				}
			}
			return errors.New("command terminated with exit code 1")
		},
	})
	ctx := context.Background()

	out, err := r.execInPodOutput(ctx, "ns", relaySourcePod, []string{testCat}, "hello")
	if err != nil || out != "hello" {
		t.Fatalf("execInPodOutput = %q, %v; want the stdin echoed back", out, err)
	}
	q := storedQuery(t, queries, "test-0/firebird")
	if !queryFlag(q, "stdin") || !slices.Equal(q["command"], []string{testCat}) {
		t.Fatalf("firebird exec request query = %v", q)
	}

	var stdout bytes.Buffer
	target := execTarget{namespace: "ns", pod: relaySourcePod, container: relayContainer, command: []string{testCat, "/a b"}}
	if err := r.execStream(ctx, target, nil, &stdout); err != nil {
		t.Fatal(err)
	}
	if stdout.String() != "from the init container" {
		t.Fatalf("stdout = %q", stdout.String())
	}
	q = storedQuery(t, queries, relaySourceKey)
	if queryFlag(q, "stdin") || !slices.Equal(q["command"], []string{testCat, "/a b"}) || !queryFlag(q, "stdout") {
		t.Fatalf("replica-seed exec request query = %v", q)
	}

	err = r.execStream(ctx, execTarget{namespace: "ns", pod: relaySourcePod, container: "noisy"}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "exit code 1") {
		t.Fatalf("execStream = %v, want the command's failure", err)
	}
	if len(err.Error()) > execStderrLimit+200 {
		t.Fatalf("error message is %d bytes long, stderr not capped at %d", len(err.Error()), execStderrLimit)
	}
}

// zeroes is an endless stream.
type zeroes struct{}

func (zeroes) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// eofOnError reads r, turning any error into io.EOF.
type eofOnError struct{ r io.Reader }

func (e eofOnError) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil {
		err = io.EOF
	}
	return n, err
}

func TestExecRelay(t *testing.T) {
	const size = 8 << 20
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*7 + i/251)
	}
	src := execTarget{namespace: "ns", pod: relaySourcePod, container: relayContainer, command: []string{testCat, "/data/test.fdb"}}
	dst := execTarget{namespace: "ns", pod: relayDestinationPod, container: relayContainer,
		command: []string{"sh", "-c", "cat > /data/test.fdb.partial"}}

	// cat on the destination side: copies its stdin, succeeds on EOF. The
	// remote command never sees why its stdin ended: the SPDY executor
	// just closes the stream when reading opts.Stdin fails, so cat gets a
	// clean EOF (as confirmed on Kind), and the fake does the same.
	catInto := func(received *bytes.Buffer) fakeExecHandler {
		return func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
			_, err := io.Copy(received, eofOnError{opts.Stdin})
			if err == nil {
				_, err = io.WriteString(opts.Stdout, "done")
			}
			return err
		}
	}
	endlessSource := func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
		_, err := io.Copy(opts.Stdout, zeroes{})
		return err
	}
	ctx := func(t *testing.T) context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		t.Cleanup(cancel)
		return ctx
	}

	t.Run("relays the whole stream", func(t *testing.T) {
		var received bytes.Buffer
		r, queries := fakeExecReconciler(t, map[string]fakeExecHandler{
			relaySourceKey: func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
				_, err := io.Copy(opts.Stdout, bytes.NewReader(data))
				return err
			},
			relayDestinationKey: catInto(&received),
		})
		var dstOut bytes.Buffer
		var progress atomic.Int64
		n, err := r.execRelay(ctx(t), src, dst, &dstOut, &progress)
		if err != nil {
			t.Fatal(err)
		}
		if n != size || !bytes.Equal(received.Bytes(), data) {
			t.Fatalf("relayed %d bytes, destination got %d (equal: %v), want %d", n, received.Len(),
				bytes.Equal(received.Bytes(), data), size)
		}
		if progress.Load() != size {
			t.Fatalf("progress = %d, want %d", progress.Load(), size)
		}
		if dstOut.String() != "done" {
			t.Fatalf("destination stdout = %q", dstOut.String())
		}
		if q := storedQuery(t, queries, relaySourceKey); queryFlag(q, "stdin") {
			t.Fatalf("source exec asked for stdin: %v", q)
		}
		if q := storedQuery(t, queries, relayDestinationKey); !queryFlag(q, "stdin") {
			t.Fatalf("destination exec didn't ask for stdin: %v", q)
		}
	})

	t.Run("source failing mid-stream", func(t *testing.T) {
		// The destination sees a clean EOF and succeeds with a truncated
		// copy, as confirmed on Kind: only execRelay's error tells.
		var received bytes.Buffer
		r, _ := fakeExecReconciler(t, map[string]fakeExecHandler{
			relaySourceKey: func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
				if _, err := opts.Stdout.Write(data[:1<<20]); err != nil {
					return err
				}
				return errors.New("command terminated with exit code 1")
			},
			relayDestinationKey: catInto(&received),
		})
		n, err := r.execRelay(ctx(t), src, dst, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "relay source test-0/replica-seed failed") {
			t.Fatalf("execRelay = %v, want the source's failure", err)
		}
		if strings.Contains(err.Error(), "relay destination") {
			t.Fatalf("execRelay = %v, reports the destination failing on a clean EOF", err)
		}
		if n != 1<<20 || received.Len() != 1<<20 {
			t.Fatalf("relayed %d bytes, destination got %d, want %d", n, received.Len(), 1<<20)
		}
	})

	t.Run("destination failing stops the source", func(t *testing.T) {
		r, _ := fakeExecReconciler(t, map[string]fakeExecHandler{
			relaySourceKey: endlessSource,
			relayDestinationKey: func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
				if _, err := io.CopyN(io.Discard, opts.Stdin, 1<<20); err != nil {
					return err
				}
				return errors.New("No space left on device")
			},
		})
		_, err := r.execRelay(ctx(t), src, dst, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "relay destination test-replica-0/replica-seed failed") ||
			!strings.Contains(err.Error(), "No space left on device") {
			t.Fatalf("execRelay = %v, want the destination's failure", err)
		}
		if strings.Contains(err.Error(), "relay source") {
			t.Fatalf("execRelay = %v, reports the source stopping because of the destination", err)
		}
	})

	t.Run("destination exiting early stops the source", func(t *testing.T) {
		r, _ := fakeExecReconciler(t, map[string]fakeExecHandler{
			relaySourceKey: endlessSource,
			relayDestinationKey: func(_ context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
				_, err := io.CopyN(io.Discard, opts.Stdin, 10)
				return err
			},
		})
		_, err := r.execRelay(ctx(t), src, dst, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "exited before reading the whole stream") {
			t.Fatalf("execRelay = %v, want the destination exiting early", err)
		}
	})

	t.Run("cancelled context", func(t *testing.T) {
		r, _ := fakeExecReconciler(t, map[string]fakeExecHandler{
			relaySourceKey: func(ctx context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
				<-ctx.Done()
				return ctx.Err()
			},
			relayDestinationKey: func(ctx context.Context, _ url.Values, opts remotecommand.StreamOptions) error {
				<-ctx.Done()
				return ctx.Err()
			},
		})
		cctx, cancel := context.WithCancel(ctx(t))
		cancel()
		if _, err := r.execRelay(cctx, src, dst, nil, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("execRelay = %v, want context.Canceled", err)
		}
	})
}

func TestLimitedBuffer(t *testing.T) {
	b := &limitedBuffer{limit: 5}
	for _, s := range []string{"abc", "defg", "hij"} {
		if n, err := b.Write([]byte(s)); n != len(s) || err != nil {
			t.Fatalf("Write(%q) = %d, %v", s, n, err)
		}
	}
	if b.String() != "abcde" {
		t.Fatalf("got %q, want %q", b.String(), "abcde")
	}
}
