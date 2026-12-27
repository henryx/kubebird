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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
)

const (
	// ProxyPort is the port the proxy listens on.
	ProxyPort = 13050

	// ProxyConnectTimeout bounds a connection to a replica, its name's
	// lookup included. Left to itself, Linux tries an address that doesn't
	// answer for over two minutes, holding the primary's commits, and
	// Firebird's ConnectionTimeout doesn't change it.
	ProxyConnectTimeout = 3 * time.Second

	// ProxySilenceTimeout is how long a connected replica may leave what's
	// sent to it unacknowledged. Left to itself, Linux sends it again for
	// about fifteen minutes. It's the replica's kernel that acknowledges, so
	// a busy server isn't taken for a lost one.
	ProxySilenceTimeout = 10 * time.Second

	// Keepalive probes notice, in about ProxySilenceTimeout, a replica lost
	// while the primary waits for its answer, with nothing left to send.
	proxyKeepAliveIdle     = 4 * time.Second
	proxyKeepAliveInterval = 2 * time.Second
	proxyKeepAliveCount    = 3

	// proxyAnswerTimeout bounds the exchange telling the primary that a
	// replica can't be reached.
	proxyAnswerTimeout = 2 * time.Second

	// Firebird's wire protocol, for that answer.
	opResponse      = 9
	statusGDSCode   = 1
	statusString    = 2
	statusEnd       = 0
	iscNetworkError = 335544721
)

// Proxy forwards the primary's replication connections to its replicas, so
// that a replica which stops answering fails them within seconds. The
// replica is told by the loopback address connected to (ProxyAddress), so
// scaling changes nothing in the primary's pod template.
type Proxy struct {
	// Target is the replicas' address, with %d for the member's number.
	Target string

	Log logr.Logger

	// dial replaces the connection to a replica in tests.
	dial func(ctx context.Context, target string) (net.Conn, error)
}

// ProxyAddress returns the loopback address the replica of the given
// member number is reached on through the proxy: 127.1.0.0 plus the number.
func ProxyAddress(member int) string {
	return fmt.Sprintf("127.1.%d.%d", member>>8&0xff, member&0xff)
}

// proxiedMember returns the member number ProxyAddress made address from.
func proxiedMember(address net.Addr) (int, bool) {
	tcp, ok := address.(*net.TCPAddr)
	if !ok {
		return 0, false
	}
	ip := tcp.IP.To4()
	if ip == nil || ip[0] != 127 || ip[1] != 1 {
		return 0, false
	}
	return int(ip[2])<<8 | int(ip[3]), true
}

// Run serves until ctx is done, then closes every connection.
func (p *Proxy) Run(ctx context.Context) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", fmt.Sprintf(":%d", ProxyPort))
	if err != nil {
		return fmt.Errorf("failed to listen for replication connections: %w", err)
	}
	return p.serve(ctx, listener)
}

func (p *Proxy) serve(ctx context.Context, listener net.Listener) error {
	defer context.AfterFunc(ctx, func() { _ = listener.Close() })()
	var connections sync.WaitGroup
	defer connections.Wait()
	for {
		local, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("failed to accept a replication connection: %w", err)
		}
		connections.Go(func() { p.forward(ctx, local) })
	}
}

func (p *Proxy) forward(ctx context.Context, local net.Conn) {
	defer func() { _ = local.Close() }()
	// The port is bound on every address, since 127.1.0.0/16 can't be bound
	// as a whole: only loopback connections pass.
	member, ok := proxiedMember(local.LocalAddr())
	if !ok {
		return
	}
	target := fmt.Sprintf(p.Target, member)
	remote, err := p.connect(ctx, target)
	if err != nil {
		p.Log.Error(err, "Failed to connect to the replica", "replica", target)
		answerUnreachable(local, ProxyAddress(member))
		return
	}
	defer func() { _ = remote.Close() }()
	defer context.AfterFunc(ctx, func() {
		_ = local.Close()
		_ = remote.Close()
	})()

	// Either side ending ends both: Firebird never half-closes. The error
	// Firebird then logs names no replica, rightly so: it stops replicating
	// what the session changes to all of them.
	done := make(chan error, 2)
	go func() {
		_, err := io.Copy(remote, local)
		done <- err
	}()
	go func() {
		_, err := io.Copy(local, remote)
		done <- err
	}()
	if err := <-done; err != nil && ctx.Err() == nil {
		p.Log.Error(err, "Lost a replication connection", "replica", target)
	}
}

// answerUnreachable answers the primary's connection request with the error
// Firebird raises itself for a host it can't reach, naming host. Closing the
// connection instead would log an error naming no replica, so every one of
// them would be seeded again, though the others miss nothing.
func answerUnreachable(local net.Conn, host string) {
	if err := local.SetDeadline(time.Now().Add(proxyAnswerTimeout)); err != nil {
		return
	}
	if _, err := local.Read(make([]byte, 1<<16)); err != nil {
		return
	}
	if _, err := local.Write(networkErrorResponse(host)); err != nil {
		return
	}
	// Until the primary closes: closing first could reset the connection
	// before it reads the answer.
	_, _ = io.Copy(io.Discard, local)
}

// networkErrorResponse encodes an op_response packet with the status vector
// isc_network_error, host.
func networkErrorResponse(host string) []byte {
	var b []byte
	for _, word := range []uint32{opResponse, 0 /* object */, 0, 0 /* blob ID */, 0, /* data */
		statusGDSCode, iscNetworkError, statusString, uint32(len(host))} {
		b = binary.BigEndian.AppendUint32(b, word)
	}
	b = append(b, host...)
	for len(b)%4 != 0 {
		b = append(b, 0)
	}
	return binary.BigEndian.AppendUint32(b, statusEnd)
}

func (p *Proxy) connect(ctx context.Context, target string) (net.Conn, error) {
	if p.dial != nil {
		return p.dial(ctx, target)
	}
	dialer := net.Dialer{
		Timeout: ProxyConnectTimeout,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     proxyKeepAliveIdle,
			Interval: proxyKeepAliveInterval,
			Count:    proxyKeepAliveCount,
		},
		Control: setSilenceTimeout,
	}
	return dialer.DialContext(ctx, "tcp", target)
}

func setSilenceTimeout(_, _ string, raw syscall.RawConn) error {
	var optErr error
	err := raw.Control(func(fd uintptr) {
		optErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, int(ProxySilenceTimeout.Milliseconds()))
	})
	return errors.Join(err, optErr)
}
