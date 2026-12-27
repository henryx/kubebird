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
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

// startProxy serves a Proxy whose replicas are reached with dial, returning
// a function connecting to it on a loopback address.
func startProxy(t *testing.T, dial func(context.Context, string) (net.Conn, error)) func(string) net.Conn {
	t.Helper()
	listener, err := net.Listen("tcp4", ":0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	p := &Proxy{Target: "test-%d-0:3050", Log: logr.Discard(), dial: dial}
	go func() { done <- p.serve(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return func(address string) net.Conn {
		t.Helper()
		conn, err := net.DialTCP("tcp4", nil,
			&net.TCPAddr{IP: net.ParseIP(address), Port: listener.Addr().(*net.TCPAddr).Port})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		return conn
	}
}

// TestProxy checks a connection reaches the replica its address names, both
// ways, and that either side closing it closes the other.
func TestProxy(t *testing.T) {
	replicas := make(chan net.Conn, 1)
	targets := make(chan string, 1)
	connect := startProxy(t, func(_ context.Context, target string) (net.Conn, error) {
		near, far := net.Pipe()
		targets <- target
		replicas <- far
		return near, nil
	})
	for _, replicaFirst := range []bool{false, true} {
		conn := connect(ProxyAddress(258))
		if got := <-targets; got != "test-258-0:3050" {
			t.Fatalf("connected to %s", got)
		}
		replica := <-replicas
		buf := make([]byte, 4)
		for _, ends := range [][2]net.Conn{{conn, replica}, {replica, conn}} {
			if _, err := ends[0].Write([]byte("ping")); err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(ends[1], buf); err != nil || string(buf) != "ping" {
				t.Fatalf("read %q, %v", buf, err)
			}
		}
		first, second := conn, replica
		if replicaFirst {
			first, second = replica, conn
		}
		_ = first.Close()
		if _, err := second.Read(buf); err == nil {
			t.Fatalf("replica first %v: the other side stayed open", replicaFirst)
		}
	}
}

// TestProxyNamesUnreachableReplica checks the primary is told which replica
// can't be reached, in a packet confirmed against Firebird 4.0.3 and 5.0.4.
func TestProxyNamesUnreachableReplica(t *testing.T) {
	conn := startProxy(t, func(context.Context, string) (net.Conn, error) {
		return nil, errors.New("no answer")
	})(ProxyAddress(2))
	if _, err := conn.Write([]byte("connect")); err != nil {
		t.Fatal(err)
	}
	want := "\x00\x00\x00\x09" + strings.Repeat("\x00", 16) + "\x00\x00\x00\x01\x14\x00\x01\x91" +
		"\x00\x00\x00\x02\x00\x00\x00\x09127.1.0.2\x00\x00\x00" + "\x00\x00\x00\x00"
	got := make([]byte, len(want))
	if _, err := io.ReadFull(conn, got); err != nil || string(got) != want {
		t.Fatalf("answer = %q, %v; want %q", got, err, want)
	}
}

// TestProxyRefusesOtherAddresses checks the proxy, bound on every address,
// is no way to the replicas from elsewhere.
func TestProxyRefusesOtherAddresses(t *testing.T) {
	connect := startProxy(t, func(context.Context, string) (net.Conn, error) {
		t.Error("connected to a replica")
		return nil, errors.New("refused")
	})
	if _, err := connect("127.0.0.1").Read(make([]byte, 1)); err == nil {
		t.Fatal("not refused")
	}
}
