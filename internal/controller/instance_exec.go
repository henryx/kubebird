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
	"strings"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
)

// execStderrLimit caps how much of an exec's stderr is kept for its error
// message, so a command that keeps writing to stderr during a long stream
// can't grow the operator's memory.
const execStderrLimit = 64 << 10

// executorFactory creates the executor running a pod exec request. It's
// remotecommand.NewSPDYExecutor unless a test replaces it.
type executorFactory func(config *rest.Config, method string, u *url.URL) (remotecommand.Executor, error)

// execTarget names the container an exec runs in, and its command.
type execTarget struct {
	namespace string
	pod       string
	container string
	command   []string
}

// execInPod runs command inside the firebird container of podName, with
// no stdin, and discards its stdout. Never put a password in command: use
// execInPodWithSecrets instead.
func (r *InstanceReconciler) execInPod(ctx context.Context, namespace, podName string, command []string) error {
	_, err := r.execInPodOutput(ctx, namespace, podName, command, "")
	return err
}

// execInPodOutput behaves like execInPod, but pipes stdin in as the
// command's stdin and returns its stdout instead of discarding it.
func (r *InstanceReconciler) execInPodOutput(ctx context.Context, namespace, podName string, command []string, stdin string) (string, error) {
	var stdout bytes.Buffer
	target := execTarget{namespace: namespace, pod: podName, container: containerName, command: command}
	if err := r.execStream(ctx, target, strings.NewReader(stdin), &stdout); err != nil {
		return "", err
	}
	return stdout.String(), nil
}

// execStream runs target's command in its container, streaming stdin (if
// not nil) into it and its stdout into stdout (discarded if nil), without
// buffering either: a multi-gigabyte stream costs no memory. The container
// can be an init container that's still running. Never put a password in
// the command (see secretCommand).
func (r *InstanceReconciler) execStream(ctx context.Context, target execTarget, stdin io.Reader, stdout io.Writer) error {
	req := r.ClientSet.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(target.namespace).
		Name(target.pod).
		SubResource("exec")
	req.VersionedParams(&corev1.PodExecOptions{
		Container: target.container,
		Command:   target.command,
		Stdin:     stdin != nil,
		Stdout:    true,
		Stderr:    true,
	}, scheme.ParameterCodec)

	newExecutor := r.newExecutor
	if newExecutor == nil {
		newExecutor = remotecommand.NewSPDYExecutor
	}
	executor, err := newExecutor(r.RestConfig, http.MethodPost, req.URL())
	if err != nil {
		return fmt.Errorf("failed to create exec executor: %w", err)
	}

	if stdout == nil {
		stdout = io.Discard
	}
	stderr := &limitedBuffer{limit: execStderrLimit}
	if err := executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: stderr,
	}); err != nil {
		return fmt.Errorf("exec failed: %w (stderr: %s)", err, stderr.String())
	}
	return nil
}

// execRelay streams src's stdout into dst's stdin, both run through the API
// server's exec, and returns the number of bytes relayed. Nothing is
// buffered beyond what's in flight. dst's own stdout goes to dstStdout
// (discarded if nil). When progress isn't nil, every byte relayed is added
// to it as it goes, for reporting a long copy while it runs.
//
// A failure on either side stops the other: the pipe is closed with the
// error, and both execs share a context cancelled on return. But a source
// failing mid-stream still reaches dst as a clean end of its stdin
// (confirmed on Kind: "cat > file" exits 0 with the truncated data), so
// dst's command must never treat EOF as success, e.g. by renaming the file
// it wrote: a caller has to check the result (an error from execRelay, a
// checksum) before using what dst wrote.
func (r *InstanceReconciler) execRelay(ctx context.Context, src, dst execTarget, dstStdout io.Writer,
	progress *atomic.Int64) (int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	pr, pw := io.Pipe()
	relayed := &countingWriter{w: pw, progress: progress}
	srcDone := make(chan error, 1)
	go func() {
		err := r.execStream(ctx, src, nil, relayed)
		// nil closes the pipe with a plain EOF, ending dst's stdin.
		pw.CloseWithError(err)
		srcDone <- err
	}()

	dstErr := r.execStream(ctx, dst, pr, dstStdout)
	// Whether dst failed or exited without reading everything, the source
	// must not block on a pipe nobody reads any more.
	if dstErr != nil {
		pr.CloseWithError(dstErr)
		cancel()
	} else {
		pr.CloseWithError(errRelayDestinationClosed)
	}
	srcErr := <-srcDone

	n := relayed.n.Load()
	if dstErr != nil {
		err := fmt.Errorf("relay destination %s/%s failed: %w", dst.pod, dst.container, dstErr)
		// Unless the source only stopped because dst did.
		if srcErr != nil && !errors.Is(srcErr, context.Canceled) && !errors.Is(srcErr, dstErr) {
			err = errors.Join(err, fmt.Errorf("relay source %s/%s failed: %w", src.pod, src.container, srcErr))
		}
		return n, err
	}
	if srcErr != nil {
		if errors.Is(srcErr, errRelayDestinationClosed) {
			return n, fmt.Errorf("relay destination %s/%s exited before reading the whole stream", dst.pod, dst.container)
		}
		return n, fmt.Errorf("relay source %s/%s failed: %w", src.pod, src.container, srcErr)
	}
	return n, nil
}

// errRelayDestinationClosed is what the source of execRelay sees when its
// destination exited, successfully, without reading the whole stream.
var errRelayDestinationClosed = errors.New("relay destination closed its stdin")

// countingWriter counts the bytes written through it, also adding them to
// progress when it isn't nil.
type countingWriter struct {
	w        io.Writer
	n        atomic.Int64
	progress *atomic.Int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n.Add(int64(n))
	if c.progress != nil {
		c.progress.Add(int64(n))
	}
	return n, err
}

// limitedBuffer keeps the first limit bytes written to it and drops the
// rest, never failing a write.
type limitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if room := b.limit - b.buf.Len(); room > 0 {
		b.buf.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string { return b.buf.String() }

// secret is an exec argument, such as a password, that must not be sent as
// part of the exec request (see secretCommand).
type secret string

// secretCommand renders args, each a string or a secret, as the command
// and stdin prefix to exec. A pod exec's command travels in the request
// URL's query string, which API server audit logs record from the Metadata
// level up, so a password passed as a plain argument would end up there.
// Each secret is instead written to stdin, one per line, read back by a
// wrapping sh and passed on to the program as an argument from there. The
// program's own stdin (e.g. an isql script) follows the secrets: sh's read
// takes a pipe one byte at a time, so it stops right after the last
// secret's line and leaves the rest to the program it execs.
func secretCommand(args ...any) ([]string, string, error) {
	var script, stdin strings.Builder
	argv := make([]string, 0, len(args))
	n := 0
	for _, arg := range args {
		switch v := arg.(type) {
		case string:
			argv = append(argv, shellQuote(v))
		case secret:
			if strings.ContainsAny(string(v), "\r\n") {
				return nil, "", errors.New("a password can't contain a line break")
			}
			n++
			fmt.Fprintf(&script, "IFS= read -r S%d || { echo 'failed to read a secret from stdin' >&2; exit 1; }\n", n)
			stdin.WriteString(string(v) + "\n")
			argv = append(argv, fmt.Sprintf(`"$S%d"`, n))
		default:
			return nil, "", fmt.Errorf("unsupported exec argument type %T", arg)
		}
	}
	script.WriteString("exec " + strings.Join(argv, " ") + "\n")
	return []string{"sh", "-c", script.String()}, stdin.String(), nil
}

// shellQuote single-quotes s for sh.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// execInPodWithSecrets runs args (see secretCommand) inside the firebird
// container of podName, with stdin as the program's own stdin, and returns
// its stdout.
func (r *InstanceReconciler) execInPodWithSecrets(ctx context.Context, namespace, podName, stdin string, args ...any) (string, error) {
	command, secrets, err := secretCommand(args...)
	if err != nil {
		return "", err
	}
	return r.execInPodOutput(ctx, namespace, podName, command, secrets+stdin)
}
