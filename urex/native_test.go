// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/iofd"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/internal/testalloc"
	wsurex "code.hybscloud.com/zws/urex"
)

func native(t *testing.T, options wsurex.Options, onReady func(*wsurex.Binding, *zh2.Conn)) (*urex.Runtime, *wsurex.Binding) {
	t.Helper()
	return nativeHTTP(t, options, onReady, nil)
}

func nativeHTTP(t *testing.T, options wsurex.Options, onReady func(*wsurex.Binding, *zh2.Conn), onHeaders func(zh2.StreamRef, []zh2.Header, bool)) (*urex.Runtime, *wsurex.Binding) {
	t.Helper()
	parent := h2urex.Options{Residents: 1, Quantum: 2, Core: zh2.Options{
		Streams: 4, Commands: 4, CommandBytes: 1024, HeaderBlockBytes: 16384, OnHeaders: onHeaders,
	}}
	return nativeParent(t, options, parent, onReady)
}

func nativeParent(t *testing.T, options wsurex.Options, parent h2urex.Options, onReady func(*wsurex.Binding, *zh2.Conn)) (*urex.Runtime, *wsurex.Binding) {
	t.Helper()
	return nativeWithDriver(t, options, parent, onReady, nil, false)
}

func nativeWithDriver(t *testing.T, options wsurex.Options, parent h2urex.Options, onReady func(*wsurex.Binding, *zh2.Conn), work *urex.Driver, inside bool) (*urex.Runtime, *wsurex.Binding) {
	t.Helper()
	b, err := wsurex.New(wsopts(options))
	if err != nil {
		t.Fatal(err)
	}
	parent.Core.OnComplete = returnTicket
	if onReady != nil {
		parent.Core.OnReady = func(c *zh2.Conn) { onReady(b, c) }
	}
	parent.Core, err = b.Wrap(parent.Core)
	if err != nil {
		t.Fatal(err)
	}
	h, err := h2urex.New(parent)
	if err != nil {
		t.Fatal(err)
	}
	ro, err := h.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	ro.Options = []func(*uring.Options){func(o *uring.Options) { o.Entries = uring.EntriesPico; o.LockedBufferMem = 1 << 18 }}
	mount := b.Middleware(h)
	var handler urex.Handler
	switch {
	case work == nil:
		handler = mount(urex.NoopHandler{})
	case inside:
		handler = urex.Apply(urex.NoopHandler{}, mount, work.Middleware())
	default:
		handler = urex.Apply(urex.NoopHandler{}, work.Middleware(), mount)
	}
	handler = urex.Apply(handler,
		urex.AcceptMiddleware(func(urex.Handler) func(context.Context, urex.Conn, urex.Listener) {
			return func(context.Context, urex.Conn, urex.Listener) {}
		}),
		urex.ConnectMiddleware(func(urex.Handler) func(context.Context, urex.Conn) { return func(context.Context, urex.Conn) {} }),
		urex.DisconnectMiddleware(func(urex.Handler) func(context.Context, urex.Conn) { return func(context.Context, urex.Conn) {} }),
		urex.CloseMiddleware(func(urex.Handler) func(context.Context, int32) { return func(context.Context, int32) {} }),
		urex.StopMiddleware(func(urex.Handler) func(context.Context) { return func(context.Context) {} }))
	r, err := urex.NewRuntime(handler, ro)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Shutdown(); err != nil {
			t.Error(err)
		}
	})
	if err = r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return r, b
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

func TestNativeBothRolesAndMandatoryLifecycle(t *testing.T) {
	var client, server wsurex.Session
	var cc, sc *zws.Conn
	received := 0
	closed := 0
	core := zws.Options{OnComplete: func(t zws.Ticket) { _ = t.Return() }, OnClose: func(_ *zws.Conn, e error) {
		if e != nil {
			t.Error(e)
		}
		closed++
	}}
	so := core
	so.OnChunk = func(_ *zws.Conn, c zws.Chunk) { received += len(c.Data) }
	var parent *zh2.Conn
	sr, serverBinding := native(t, wsurex.Options{Sessions: 1, Quantum: 1, WriteBytes: 7, Accept: accept, Core: so, OnOpen: func(s wsurex.Session) { server = s; sc = s.Core() }}, nil)
	cr, clientBinding := native(t, wsurex.Options{Sessions: 1, Quantum: 1, WriteBytes: 7, Core: core, OnOpen: func(s wsurex.Session) { client = s; cc = s.Core() }}, func(_ *wsurex.Binding, c *zh2.Conn) {
		parent = c
	})
	conn, err := cr.Connect("tcp4", listen(t, sr))
	if err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return parent != nil }, cr, sr)
	endpoint, ok := cr.Endpoint(conn)
	if !ok {
		t.Fatal("missing client endpoint")
	}
	if r, err := serverBinding.Open(parent, request); err != zws.ErrStale || r != (zh2.StreamRef{}) {
		t.Fatalf("opening with another binding's core: %v, %v", r, err)
	}
	if r, err := serverBinding.OpenEndpoint(endpoint, request); err != zws.ErrStale || r != (zh2.StreamRef{}) {
		t.Fatalf("opening with another binding's endpoint: %v, %v", r, err)
	}
	if r, err := clientBinding.OpenEndpoint(endpoint, request); err != nil || r.ID() != 1 || client.Valid() {
		t.Fatalf("opening on client endpoint: stream=%d, session live=%t, err=%v", r.ID(), client.Valid(), err)
	}
	pollNative(t, func() bool { return client.Valid() && server.Valid() }, cr, sr)
	if string(client.Subprotocol()) != "chat" || string(server.Subprotocol()) != "chat" {
		t.Fatalf("negotiated client=%q server=%q", client.Subprotocol(), server.Subprotocol())
	}
	payload := bytes.Repeat([]byte("abc"), 100)
	if _, err := client.Send(zws.OpText, payload); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return received == len(payload) }, cr, sr)
	if err := client.Close(zws.CloseNormal, nil, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return closed == 2 }, cr, sr)
	if !cc.Retired() || !sc.Retired() {
		t.Fatal("native close left obligations")
	}
	if err := cr.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if r, err := clientBinding.OpenEndpoint(endpoint, request); err != zws.ErrStale || r != (zh2.StreamRef{}) {
		t.Fatalf("opening after parent shutdown: %v, %v", r, err)
	}
}

func TestNativeMessageWithOneOutputBlock(t *testing.T) {
	const wireBytes = 16 << 10
	payload := make([]byte, wireBytes-4) // A server binary frame has a four-byte header at this size.
	for i := range payload {
		payload[i] = byte(i ^ (i >> 8))
	}
	policy, err := urex.NewPolicy(urex.PolicyOptions[struct{}]{
		Residents: 1, Inbound: 1, Outbound: 1, Reservations: 16, ControlReservations: 4,
		Budget:         urex.Resources{Bytes: 65536, Blocks: 3, Records: 1, Spans: 8, Requests: 8, Receipts: 4, Waiters: 4},
		ControlReserve: urex.Resources{Requests: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	var server, client wsurex.Session
	sr, _ := nativeParent(t, wsurex.Options{
		Sessions: 1, Accept: accept, WriteBytes: wireBytes, OnOpen: func(s wsurex.Session) { server = s },
	}, h2urex.Options{Residents: 1, Policy: policy, Check: policy.Check, Core: zh2.Options{CommandBytes: wireBytes}}, nil)
	messages := 0
	cr, _ := native(t, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { client = s },
		Core: zws.Options{AssemblyBytes: len(payload), OnMessage: func(_ *zws.Conn, m zws.Message) {
			messages++
			if m.Opcode != zws.OpBinary || !bytes.Equal(m.Payload, payload) {
				t.Errorf("peer received opcode %d and %d bytes", m.Opcode, len(m.Payload))
			}
		}},
	}, func(b *wsurex.Binding, c *zh2.Conn) {
		if _, err := b.Open(c, request); err != nil {
			t.Error(err)
		}
	})
	if _, err := cr.Connect("tcp4", listen(t, sr)); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return server.Valid() && client.Valid() }, sr, cr)
	ticket, err := server.Send(zws.OpBinary, payload)
	if err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool {
		r, ok := ticket.Observe()
		return ok && r.Done && messages > 0
	}, sr, cr)
	result, _ := ticket.Observe()
	if messages != 1 || result != (zws.Result{Done: true, Released: true, Written: len(payload), WireWritten: wireBytes}) {
		t.Fatalf("peer deliveries=%d, sender receipt=%+v", messages, result)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestOpenEndpointBeforeMount(t *testing.T) {
	b, err := wsurex.New(wsurex.Options{Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := b.OpenEndpoint(urex.Endpoint{}, request); err != zws.ErrTransition || r != (zh2.StreamRef{}) {
		t.Fatalf("opening before mount: %v, %v", r, err)
	}
}

func TestNativeStopBeforeFirstCleanupStep(t *testing.T) {
	sr, _ := native(t, wsurex.Options{Accept: accept}, nil)
	var client *wsurex.Binding
	var endpoint urex.Endpoint
	var ready bool
	var retry zh2.StreamRef
	var cause error
	// Register the application after the WebSocket driver. Its stop
	// callback runs while the HTTP/2 endpoint is still attached.
	app, err := urex.NewDriver(urex.DriverOptions{
		Step: func(_ time.Time, stop bool) urex.DriverState { return urex.DriverState{Retired: stop} },
		Stop: func() {
			if ready {
				retry, cause = client.OpenEndpoint(endpoint, request)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cr, client := nativeWithDriver(t, wsurex.Options{}, roleParent(1),
		func(*wsurex.Binding, *zh2.Conn) { ready = true }, app, false)
	conn, err := cr.Connect("tcp4", listen(t, sr))
	if err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return ready }, cr, sr)
	var ok bool
	if endpoint, ok = cr.Endpoint(conn); !ok {
		t.Fatal("missing client endpoint")
	}
	if err := cr.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if retry != (zh2.StreamRef{}) || cause != zws.ErrClosed {
		t.Fatalf("opening from later stop callback returned stream %d, %v", retry.ID(), cause)
	}
}

func TestNativeForcedShutdownRevokesChild(t *testing.T) {
	var server wsurex.Session
	var core *zws.Conn
	closed := 0
	sr, _ := native(t, wsurex.Options{Accept: accept, OnOpen: func(s wsurex.Session) { server = s; core = s.Core() }, Core: zws.Options{OnClose: func(_ *zws.Conn, e error) {
		if e == nil {
			t.Error("forced close succeeded")
		}
		closed++
	}}}, nil)
	cr, _ := native(t, wsurex.Options{}, func(b *wsurex.Binding, c *zh2.Conn) { _, _ = b.Open(c, request) })
	if _, err := cr.Connect("tcp4", listen(t, sr)); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return server.Valid() }, cr, sr)
	if err := sr.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if closed != 1 || server.Valid() || !core.Retired() {
		t.Fatalf("forced close %d retired %t", closed, core.Retired())
	}
}

// The reference peer writes RFC wire forms directly and decodes the opening
// header block separately from either connection engine.
func writeH2(c net.Conn, typ, flags byte, id uint32, p []byte) error {
	var header [9]byte
	n := len(p)
	header[0], header[1], header[2], header[3], header[4] = byte(n>>16), byte(n>>8), byte(n), typ, flags
	binary.BigEndian.PutUint32(header[5:], id)
	if _, err := c.Write(header[:]); err != nil {
		return err
	}
	_, err := c.Write(p)
	return err
}
func readH2(c net.Conn) (byte, byte, uint32, []byte, error) {
	var h [9]byte
	if _, err := io.ReadFull(c, h[:]); err != nil {
		return 0, 0, 0, nil, err
	}
	n := int(h[0])<<16 | int(h[1])<<8 | int(h[2])
	if n > 65536 {
		return 0, 0, 0, nil, fmt.Errorf("oversized reference frame %d", n)
	}
	p := make([]byte, n)
	_, err := io.ReadFull(c, p)
	return h[3], h[4], binary.BigEndian.Uint32(h[5:]) & 0x7fffffff, p, err
}

func TestNativeClientReferencePeer(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	peer := make(chan error, 1)
	go func() {
		c, e := ln.Accept()
		if e != nil {
			peer <- e
			return
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		preface := make([]byte, 24)
		if _, e = io.ReadFull(c, preface); e != nil {
			peer <- e
			return
		}
		if string(preface) != "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" {
			peer <- fmt.Errorf("bad preface")
			return
		}
		if e = writeH2(c, 4, 0, 0, []byte{0, 8, 0, 0, 0, 1}); e != nil {
			peer <- e
			return
		}
		var id uint32
		for id == 0 {
			typ, flags, sid, block, err := readH2(c)
			if err != nil {
				peer <- err
				return
			}
			if typ == 4 && flags == 0 {
				_ = writeH2(c, 4, 1, 0, nil)
			}
			if typ == 1 {
				if flags != 4 {
					peer <- fmt.Errorf("request flags %x", flags)
					return
				}
				if err := checkBlock(block, connectFields()); err != nil {
					peer <- err
					return
				}
				id = sid
			}
		}
		_ = writeH2(c, 1, 4, id, []byte{0x88}) // Static HPACK :status 200.
		_ = writeH2(c, 0, 0, id, []byte{0x81, 2, 'h', 'i'})
		// The peer sent its controls before seeing the client's response Close.
		_ = writeH2(c, 0, 0, id, []byte{0x88, 2, 3, 232})
		_ = writeH2(c, 0, 0, id, []byte{0x89, 1, 'q', 0x8a})
		_ = writeH2(c, 0, 1, id, []byte{1, 'p'})
		var data []byte
		for {
			typ, flags, sid, p, err := readH2(c)
			if err != nil {
				peer <- err
				return
			}
			if typ == 0 && sid == id {
				data = append(data, p...)
				if flags&1 != 0 {
					break
				}
			}
		}
		if len(data) != 8 || data[0] != 0x88 || data[1] != 0x82 || data[6]^data[2] != 3 || data[7]^data[3] != 232 {
			peer <- fmt.Errorf("invalid masked close %x", data)
			return
		}
		peer <- nil
	}()
	opens, received, pongs, closed := 0, 0, 0, 0
	r, _ := native(t, wsurex.Options{OnOpen: func(s wsurex.Session) {
		opens++
		if s.Subprotocol() != nil {
			t.Errorf("peer omitted the selection, got %q", s.Subprotocol())
		}
	}, Core: zws.Options{OnChunk: func(_ *zws.Conn, c zws.Chunk) { received += len(c.Data) }, OnPong: func(c *zws.Conn, p []byte) {
		if c.Phase() != zws.WsPhaseClosing || string(p) != "p" {
			t.Errorf("Pong %q in phase %v", p, c.Phase())
		}
		pongs++
	}, OnClose: func(_ *zws.Conn, e error) {
		if e != nil {
			t.Error(e)
		}
		closed++
	}}}, func(b *wsurex.Binding, c *zh2.Conn) {
		if _, e := b.Open(c, request); e != nil {
			t.Error(e)
		}
	})
	if _, err = r.Connect("tcp4", ln.Addr().String()); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return closed == 1 }, r)
	if err = <-peer; err != nil {
		t.Fatal(err)
	}
	if opens != 1 || received != 2 || pongs != 1 {
		t.Fatalf("opens %d bytes %d pongs %d", opens, received, pongs)
	}
}

func TestNativeCloseKeepsPongPath(t *testing.T) {
	closed := 0
	r, _ := native(t, wsurex.Options{Accept: accept,
		OnOpen: func(s wsurex.Session) {
			if err := s.Core().Close(zws.CloseNormal, nil, time.Now().Add(3*time.Second)); err != nil {
				t.Error(err)
			}
		},
		Core: zws.Options{OnClose: func(_ *zws.Conn, err error) {
			if err != nil {
				t.Error(err)
			}
			closed++
		}},
	}, nil)
	address := listen(t, r)
	result := make(chan error, 1)
	go func() {
		result <- func() error {
			c, err := net.DialTimeout("tcp4", address, time.Second)
			if err != nil {
				return err
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(5 * time.Second))
			_, _ = io.WriteString(c, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
			_ = writeH2(c, 4, 0, 0, nil)
			var headers []byte
			for _, h := range request {
				headers = append(headers, 0, byte(len(h.Name)))
				headers = append(headers, h.Name...)
				headers = append(headers, byte(len(h.Value)))
				headers = append(headers, h.Value...)
			}
			_ = writeH2(c, 1, 4, 1, headers)
			readData := func() (byte, []byte, error) {
				for {
					typ, flags, id, payload, err := readH2(c)
					if err != nil || typ == 0 && id == 1 {
						return flags, payload, err
					}
				}
			}
			flags, payload, err := readData()
			if err != nil || flags&1 != 0 || !bytes.Equal(payload, []byte{0x88, 2, 3, 232}) {
				return fmt.Errorf("Close flags %d payload %x: %v", flags, payload, err)
			}
			_ = writeH2(c, 0, 0, 1, []byte{0x89, 0x81, 1, 2, 3, 4, 'p' ^ 1})
			flags, payload, err = readData()
			if err != nil || flags&1 != 0 || !bytes.Equal(payload, []byte{0x8a, 1, 'p'}) {
				return fmt.Errorf("Pong flags %d payload %x: %v", flags, payload, err)
			}
			_ = writeH2(c, 0, 1, 1, []byte{0x88, 0x82, 1, 2, 3, 4, 3 ^ 1, 232 ^ 2})
			flags, payload, err = readData()
			if err != nil || flags&1 == 0 || len(payload) != 0 {
				return fmt.Errorf("EOF flags %d payload %x: %v", flags, payload, err)
			}
			return nil
		}()
	}()
	pollNative(t, func() bool { return closed == 1 }, r)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestNativeProvisionedMessageAllocations(t *testing.T) {
	var session wsurex.Session
	completed := 0
	r, _ := native(t, wsurex.Options{Accept: accept, OnOpen: func(s wsurex.Session) { session = s }, Core: zws.Options{OnComplete: func(ticket zws.Ticket) { _ = ticket.Return(); completed++ }}}, nil)
	peer, err := net.DialTimeout("tcp4", listen(t, r), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	_, _ = io.WriteString(peer, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
	_ = writeH2(peer, 4, 0, 0, nil)
	var headers []byte
	for _, h := range request {
		headers = append(headers, 0, byte(len(h.Name)))
		headers = append(headers, h.Name...)
		headers = append(headers, byte(len(h.Value)))
		headers = append(headers, h.Value...)
	}
	_ = writeH2(peer, 1, 4, 1, headers)
	pollNative(t, func() bool { return session.Valid() }, r)
	payload := []byte("message")
	var wait iox.Backoff
	wait.SetMax(time.Millisecond)
	run := func() {
		want := completed + 1
		if _, err := session.Send(zws.OpText, payload); err != nil {
			panic(err)
		}
		due := time.Now().Add(time.Second)
		for completed < want {
			if !time.Now().Before(due) {
				panic("message completion deadline")
			}
			err := r.Poll()
			if err == iox.ErrWouldBlock {
				wait.Wait()
			} else if err != nil {
				panic(err)
			} else {
				wait.Reset()
			}
		}
	}
	if first, reused := testalloc.Count(run); first != 0 || reused != 0 {
		t.Fatalf("native send allocations on first use = %d, across %d reuses = %d", first, testalloc.Reuses, reused)
	}
}
