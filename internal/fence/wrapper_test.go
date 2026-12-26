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
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The stubs keep the "server" in files: entrypoint.sh runs while "up"
// exists, pgrep finds firebird while it does, and pkill removes it (a TERM
// doesn't when "hang" exists). They never look at the machine's processes.
const (
	entrypointStub = `echo start >> "$STATE/log"
touch "$STATE/up"
while [ -e "$STATE/up" ]; do sleep 0.05; done
exit "${STUB_EXIT:-0}"
`
	pgrepStub = `[ -e "$STATE/up" ]
`
	pkillStub = `echo "pkill $*" >> "$STATE/log"
[ -e "$STATE/up" ] || exit 1
[ "$1" = -TERM ] && [ -e "$STATE/hang" ] && exit 0
rm -f "$STATE/up"
`
)

type wrapperRun struct {
	t      *testing.T
	state  string
	permit *Permit
	cmd    *exec.Cmd
	mu     sync.Mutex
	out    bytes.Buffer
	done   chan error
}

func (w *wrapperRun) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.Write(p)
}

func startWrapper(t *testing.T, script func(string) string, env ...string) *wrapperRun {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"entrypoint.sh": entrypointStub, "pgrep": pgrepStub, "pkill": pkillStub} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	permit, err := NewPermit(filepath.Join(dir, "permit"))
	if err != nil {
		t.Fatal(err)
	}
	w := &wrapperRun{t: t, state: dir, permit: permit, done: make(chan error, 1)}
	w.cmd = exec.Command("sh", "-c", script(permit.path))
	w.cmd.Env = append(os.Environ(), append(env, "PATH="+bin+":"+os.Getenv("PATH"), "STATE="+dir)...)
	w.cmd.Stdout, w.cmd.Stderr = w, w
	if err := w.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { w.done <- w.cmd.Wait() }()
	t.Cleanup(func() {
		_ = os.Remove(filepath.Join(dir, "up"))
		_ = w.cmd.Process.Kill()
	})
	return w
}

func (w *wrapperRun) grant(d time.Duration) {
	w.t.Helper()
	now, err := Uptime()
	if err != nil {
		w.t.Fatal(err)
	}
	if err := w.permit.Grant(now + d); err != nil {
		w.t.Fatal(err)
	}
}

func (w *wrapperRun) up() bool {
	_, err := os.Stat(filepath.Join(w.state, "up"))
	return err == nil
}

func (w *wrapperRun) log() string {
	content, _ := os.ReadFile(filepath.Join(w.state, "log"))
	return string(content)
}

func (w *wrapperRun) output() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.String()
}

func (w *wrapperRun) eventually(what string, ok func() bool) {
	w.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			w.t.Fatalf("timed out waiting for %s; output:\n%s\nlog:\n%s", what, w.output(), w.log())
		}
	}
}

func (w *wrapperRun) exited() error {
	w.t.Helper()
	select {
	case err := <-w.done:
		return err
	case <-time.After(10 * time.Second):
		w.t.Fatalf("the wrapper didn't exit; output:\n%s", w.output())
		return nil
	}
}

// TestWrapperFencesAndResumes checks the server starts only with a permit,
// is stopped through fbguard once it expires with nobody touching it, the
// container kept running, and starts again with a new one.
func TestWrapperFencesAndResumes(t *testing.T) {
	t.Parallel()
	w := startWrapper(t, wrapperScript)
	w.eventually("the hold", func() bool { return strings.Contains(w.output(), "Holding the Firebird server") })
	if w.log() != "" {
		t.Fatalf("started without a permit: %s", w.log())
	}
	w.grant(3 * time.Second)
	w.eventually("the start", w.up)
	w.eventually("the fencing", func() bool { return !w.up() && strings.Contains(w.output(), "Stopped the Firebird server") })
	if got := w.log(); got != "start\npkill -TERM -x fbguard\n" {
		t.Errorf("server calls = %q, want one start and one TERM to fbguard", got)
	}
	w.grant(time.Minute)
	w.eventually("the restart", w.up)
	if err := w.permit.Revoke(); err != nil {
		t.Fatal(err)
	}
	w.eventually("the revocation", func() bool { return !w.up() })
}

// TestWrapperRefusesInvalidPermits checks a permit from another boot, an
// expired one and a damaged one hold the server.
func TestWrapperRefusesInvalidPermits(t *testing.T) {
	t.Parallel()
	for name, content := range map[string]string{
		"another boot": "00000000-0000-0000-0000-000000000000 99999999999",
		"expired":      "BOOT 1",
		"no deadline":  "BOOT",
		"not a number": "BOOT soon",
		"empty":        "",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := startWrapper(t, wrapperScript)
			content = strings.Replace(content, "BOOT", w.permit.bootID, 1) + "\n"
			if err := os.WriteFile(w.permit.path, []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2500 * time.Millisecond)
			if w.log() != "" {
				t.Errorf("the server started with permit %q", content)
			}
		})
	}
}

// TestWrapperKillsHungServer checks a server ignoring its stop is killed.
func TestWrapperKillsHungServer(t *testing.T) {
	t.Parallel()
	w := startWrapper(t, func(permit string) string {
		script := strings.Replace(wrapperScript(permit), `"$waited" -ge 20`, `"$waited" -ge 2`, 1)
		if script == wrapperScript(permit) {
			t.Fatal("the stop timeout isn't where the test expects it")
		}
		return script
	})
	if err := os.WriteFile(filepath.Join(w.state, "hang"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	w.grant(time.Minute)
	w.eventually("the start", w.up)
	if err := w.permit.Revoke(); err != nil {
		t.Fatal(err)
	}
	w.eventually("the kill", func() bool { return !w.up() })
	if got := w.log(); !strings.HasPrefix(got, "start\npkill -TERM -x fbguard\npkill -KILL -x fbguard\n") {
		t.Errorf("server calls = %q, want one TERM, then a KILL", got)
	}
}

// TestWrapperStopsWithPod checks SIGTERM stops the server cleanly, or ends
// the hold, exiting 0.
func TestWrapperStopsWithPod(t *testing.T) {
	t.Parallel()
	for _, serving := range []bool{true, false} {
		w := startWrapper(t, wrapperScript)
		if serving {
			w.grant(time.Minute)
			w.eventually("the start", w.up)
		} else {
			w.eventually("the hold", func() bool { return strings.Contains(w.output(), "Holding") })
		}
		if err := w.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := w.exited(); err != nil {
			t.Errorf("serving %v: exit = %v, want 0", serving, err)
		}
		if w.up() || serving != strings.Contains(w.log(), "pkill -TERM -x fbguard") {
			t.Errorf("serving %v: still up %v, calls %q", serving, w.up(), w.log())
		}
	}
}

// TestLivenessScript checks the probe passes while the server answers, or
// is held without a permit, and fails when a server allowed to run doesn't.
func TestLivenessScript(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	port := listener.Addr().(*net.TCPAddr).Port
	// Bound but not listening: refused, and nobody else can take it, as
	// they could a port just closed.
	closed, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Close(closed) }()
	if err := syscall.Bind(closed, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	bound, err := syscall.Getsockname(closed)
	if err != nil {
		t.Fatal(err)
	}
	closedPort := bound.(*syscall.SockaddrInet4).Port
	permit, err := NewPermit(filepath.Join(t.TempDir(), "permit"))
	if err != nil {
		t.Fatal(err)
	}
	live := func(port int) bool {
		return exec.Command("bash", "-c", livenessScript(permit.path, port)).Run() == nil
	}
	now, err := Uptime()
	if err != nil {
		t.Fatal(err)
	}
	if err := permit.Grant(now + time.Minute); err != nil {
		t.Fatal(err)
	}
	if !live(port) {
		t.Error("fails with the server answering")
	}
	if live(closedPort) {
		t.Error("passes with a server allowed to run not answering")
	}
	if err := permit.Revoke(); err != nil {
		t.Fatal(err)
	}
	if !live(closedPort) {
		t.Error("fails while the server is held")
	}
}

// TestWrapperPassesOnExit checks a server exiting by itself ends the
// container with its status, for the kubelet to restart.
func TestWrapperPassesOnExit(t *testing.T) {
	t.Parallel()
	w := startWrapper(t, wrapperScript, "STUB_EXIT=7")
	w.grant(time.Minute)
	w.eventually("the start", w.up)
	if err := os.Remove(filepath.Join(w.state, "up")); err != nil {
		t.Fatal(err)
	}
	if err := w.exited(); w.cmd.ProcessState.ExitCode() != 7 {
		t.Errorf("exit = %v, want status 7", err)
	}
}
