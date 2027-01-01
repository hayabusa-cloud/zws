// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package upgrade_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/iofd"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/upgrade"
)

const request = "GET /room?x=1 HTTP/1.1\r\nHost: example.org\r\nUpgrade: WebSocket\r\nConnection: keep-alive, Upgrade\r\nOrigin: https://example.org\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: chat, superchat\r\nSec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n\r\n"
const response = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSec-WebSocket-Protocol: chat\r\n\r\n"

func accept(_ urex.Endpoint, r upgrade.Request) (string, error) {
	if string(r.Target) != "/room?x=1" || string(r.Host) != "example.org" || string(r.Origin) != "https://example.org" || !r.Offers("chat") {
		return "", upgrade.ErrOpening
	}
	return "chat", nil
}

func budget(sessions, records int) urex.PolicyOptions[struct{}] {
	return urex.PolicyOptions[struct{}]{
		Residents: sessions, Inbound: sessions, Reservations: 16 * sessions, ControlReservations: 4 * sessions,
		Budget: urex.Resources{
			Bytes: 16384 * sessions, Blocks: 2 * sessions, Requests: 8 * sessions, Waiters: sessions,
			Records: records, Spans: records, Receipts: records,
		},
		ControlReserve: urex.Resources{Requests: 2 * sessions},
	}
}

func policyFor(t *testing.T, o urex.PolicyOptions[struct{}]) *urex.Policy[struct{}] {
	t.Helper()
	p, err := urex.NewPolicy(o)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func server(t *testing.T, o upgrade.Options, inner ...urex.Middleware) (*urex.Runtime, *upgrade.Binding, string) {
	t.Helper()
	return serverWithDisconnect(t, o, func(context.Context, urex.Conn) {}, inner...)
}

func serverWithDisconnect(t *testing.T, o upgrade.Options, disconnect func(context.Context, urex.Conn), inner ...urex.Middleware) (*urex.Runtime, *upgrade.Binding, string) {
	t.Helper()
	if o.Sessions == 0 {
		o.Sessions = 1
	}
	b, err := upgrade.New(o)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := b.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	cfg.Options = []func(*uring.Options){func(o *uring.Options) { o.Entries = uring.EntriesPico; o.LockedBufferMem = 1 << 18 }}
	base := urex.Apply(urex.NoopHandler{}, inner...)
	handler := urex.Apply(base, b.Middleware(), urex.DisconnectMiddleware(func(urex.Handler) func(context.Context, urex.Conn) {
		return disconnect
	}))
	rt, err := urex.NewRuntime(handler, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Shutdown(); err != nil {
			t.Error(err)
		}
	})
	if err = rt.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b.BoundRuntime() != rt {
		t.Fatal("binding missing from handler graph")
	}
	return rt, b, listen(t, rt)
}

func dial(t *testing.T, address string) *net.TCPConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp4", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err = conn.SetDeadline(time.Now().Add(6 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn.(*net.TCPConn)
}

func write(t *testing.T, c net.Conn, p string) {
	t.Helper()
	if _, err := io.WriteString(c, p); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, c net.Conn, want string) {
	t.Helper()
	buf := make([]byte, len(want))
	n, err := io.ReadFull(c, buf)
	if err != nil || string(buf) != want {
		t.Fatalf("read %q, %v, want %q", buf[:n], err, want)
	}
}

func frame(op byte, data string) string {
	p := make([]byte, len(data)+14)
	n := zws.EncodeFrame(p, true, op, true, [4]byte{1, 2, 3, 4}, []byte(data))
	return string(p[:n])
}

func checkStaleSession(t *testing.T, s upgrade.Session) {
	t.Helper()
	if s.Valid() || s.Subprotocol() != nil || s.Core() != nil || s.Endpoint() != (urex.Endpoint{}) {
		t.Error("stale session still available")
	}
	if tk, err := s.Send(zws.OpBinary, nil); err != zws.ErrStale || tk != (zws.Ticket{}) {
		t.Errorf("stale Send returned ticket %t and error %v", tk != (zws.Ticket{}), err)
	}
	if tk, err := s.Ping(nil); err != zws.ErrStale || tk != (zws.Ticket{}) {
		t.Errorf("stale Ping returned ticket %t and error %v", tk != (zws.Ticket{}), err)
	}
	if err := s.Close(zws.CloseNormal, nil, time.Time{}); err != zws.ErrStale {
		t.Errorf("stale Close returned %v", err)
	}
}

func TestColdOpeningAndReuse(t *testing.T) {
	var current, stale upgrade.Session
	var b *upgrade.Binding
	opens, received, done, closed := 0, 0, 0, 0
	core := zws.Options{AssemblyBytes: 32, OnMessage: func(c *zws.Conn, m zws.Message) {
		if s, ok := b.Session(c); !ok || s != current || opens != received+1 {
			t.Fatal("input before publication")
		}
		received++
		if _, err := current.Send(zws.OpText, m.Payload); err != nil {
			t.Fatal(err)
		}
	}, OnComplete: func(tk zws.Ticket) {
		r, ok := tk.Observe()
		if !ok || !r.Done || r.Written != 2 || r.Err != nil || tk.Return() != nil {
			t.Fatalf("completion %+v", r)
		}
		done++
	}, OnClose: func(_ *zws.Conn, err error) {
		if err != nil {
			t.Error(err)
		}
		closed++
	}}
	rt, b, addr := server(t, upgrade.Options{Quantum: 1, Core: core, Accept: accept, OnOpen: func(s upgrade.Session) {
		if !s.Valid() || string(s.Subprotocol()) != "chat" || s.Endpoint() == (urex.Endpoint{}) || s.Core() == nil || stale.Valid() {
			t.Fatal("invalid publication")
		}
		current = s
		opens++
	}})
	for i := 1; i <= 2; i++ {
		c := dial(t, addr)
		write(t, c, request+frame(zws.OpText, "hi"))
		pollNative(t, func() bool { return done == i }, rt)
		read(t, c, response+"\x81\x02hi")
		write(t, c, frame(zws.OpClose, ""))
		if err := c.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		pollNative(t, func() bool { return closed == i }, rt)
		read(t, c, "\x88\x00")
		stale = current
		checkStaleSession(t, stale)
		_ = c.Close()
	}
	if opens != 2 || received != 2 || done != 2 {
		t.Fatal(opens, received, done)
	}
}

func TestSplitOutputAndLocalClose(t *testing.T) {
	var session upgrade.Session
	var done, closed, pong bool
	payload := bytes.Repeat([]byte{42}, 16384)
	rt, _, addr := server(t, upgrade.Options{Accept: accept, OnOpen: func(s upgrade.Session) {
		session = s
		if _, err := s.Send(zws.OpBinary, payload); err != nil {
			t.Fatal(err)
		}
	}, Core: zws.Options{OnComplete: func(tk zws.Ticket) {
		r, _ := tk.Observe()
		if r.Err != nil || tk.Return() != nil {
			t.Fatal(r)
		}
		if r.Written != 1 && r.Written != len(payload) {
			t.Fatal(r)
		}
		done = true
	}, OnPong: func(_ *zws.Conn, p []byte) { pong = string(p) == "x" }, OnClose: func(_ *zws.Conn, err error) {
		if err != nil {
			t.Error(err)
		}
		closed = true
	}}})
	c := dial(t, addr)
	write(t, c, request)
	pollNative(t, func() bool { return done }, rt)
	read(t, c, response+"\x82\x7e\x40\x00"+string(payload))
	if _, err := session.Ping([]byte("x")); err != nil {
		t.Fatal(err)
	}
	done = false
	pollNative(t, func() bool { return done }, rt)
	read(t, c, "\x89\x01x")
	write(t, c, frame(zws.OpPong, "x"))
	pollNative(t, func() bool { return pong }, rt)
	if err := session.Close(1000, nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if !session.Valid() {
		t.Fatal("session went stale before the peer replied")
	}
	if tk, err := session.Send(zws.OpText, nil); err != zws.ErrClosed || tk != (zws.Ticket{}) {
		t.Fatalf("Send during close returned ticket %t, error %v", tk != (zws.Ticket{}), err)
	}
	if tk, err := session.Ping(nil); err != zws.ErrClosed || tk != (zws.Ticket{}) {
		t.Fatalf("Ping during close returned ticket %t, error %v", tk != (zws.Ticket{}), err)
	}
	pollNative(t, func() bool { return !session.Core().Deadline().IsZero() }, rt)
	write(t, c, frame(zws.OpClose, "\x03\xe8"))
	_ = c.CloseWrite()
	pollNative(t, func() bool { return closed }, rt)
	read(t, c, "\x88\x02\x03\xe8")
}
func listen(t *testing.T, r *urex.Runtime) string {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := ln.Addr().String()
	raw, err := ln.(*net.TCPListener).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var fd iofd.FD
	var dupErr error
	if err = raw.Control(func(v uintptr) { f := iofd.FD(v); fd, dupErr = f.Dup() }); err != nil {
		t.Fatal(err)
	}
	_ = ln.Close()
	if dupErr != nil {
		t.Fatal(dupErr)
	}
	if err = r.ListenFD(int32(fd)); err != nil {
		_ = fd.Close()
		t.Fatal(err)
	}
	return address
}
func pollNative(t *testing.T, done func() bool, rs ...*urex.Runtime) {
	t.Helper()
	due := time.Now().Add(5 * time.Second)
	var wait iox.Backoff
	wait.SetMax(time.Millisecond)
	for !done() {
		if !time.Now().Before(due) {
			t.Fatal("native protocol deadline")
		}
		progress := false
		for _, r := range rs {
			err := r.Poll()
			if err == nil {
				progress = true
			} else if err != iox.ErrWouldBlock {
				t.Fatal(err)
			}
		}
		if progress {
			wait.Reset()
		} else {
			wait.Wait()
		}
	}
}
