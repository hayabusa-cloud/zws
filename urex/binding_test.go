// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/internal/testalloc"
	wsurex "code.hybscloud.com/zws/urex"
)

var request = []zh2.Header{{Name: ":method", Value: "CONNECT"}, {Name: ":protocol", Value: "websocket"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/chat"}, {Name: "sec-websocket-version", Value: "13"}, {Name: "sec-websocket-protocol", Value: "chat, other"}}

func entropy() ([4]byte, error)                          { return [4]byte{4, 3, 2, 1}, nil }
func accept(zh2.StreamRef, []zh2.Header) (string, error) { return "chat", nil }
func returnTicket(t zh2.Ticket)                          { _ = t.Return() }
func wsopts(o wsurex.Options) wsurex.Options {
	if o.Core.Mask == nil {
		o.Core.Mask = entropy
	}
	return o
}

type pair struct {
	client, server *zh2.Conn
	a, b           *wsurex.Binding
	now            time.Time
}

func newPair(t testing.TB, a, b wsurex.Options, serverOptions zh2.Options) *pair {
	t.Helper()
	return newPairWithParents(t, a, b, zh2.Options{}, serverOptions)
}

func newPairWithParents(t testing.TB, a, b wsurex.Options, clientOptions, serverOptions zh2.Options) *pair {
	t.Helper()
	p, err := connectPair(a, b, clientOptions, serverOptions)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// connectPair drives the same cores and callbacks in executable examples.
func connectPair(a, b wsurex.Options, clientOptions, serverOptions zh2.Options) (*pair, error) {
	p := &pair{now: time.Unix(100, 0)}
	var err error
	p.a, err = wsurex.New(wsopts(a))
	if err != nil {
		return nil, err
	}
	p.b, err = wsurex.New(wsopts(b))
	if err != nil {
		return nil, err
	}
	clientOptions.OnComplete = returnTicket
	ca, err := p.a.Wrap(clientOptions)
	if err != nil {
		return nil, err
	}
	serverOptions.OnComplete = returnTicket
	cb, err := p.b.Wrap(serverOptions)
	if err != nil {
		return nil, err
	}
	if err := p.start(ca, cb); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *pair) start(ca, cb zh2.Options) error {
	var err error
	p.client, err = zh2.NewConn(zh2.ClientRole, ca)
	if err != nil {
		return err
	}
	p.server, err = zh2.NewConn(zh2.ServerRole, cb)
	if err != nil {
		return err
	}
	if err := p.client.Start(); err != nil {
		return err
	}
	if err := p.server.Start(); err != nil {
		return err
	}
	return p.pump()
}

func transport(a, b *zh2.Conn) (bool, error) {
	o, err := a.NextOutput()
	if err == iox.ErrWouldBlock || err == zh2.ErrClosed {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	ready, err := o.Ready()
	if err != nil {
		return false, err
	}
	if !ready {
		return false, nil
	}
	p := o.Bytes()
	_ = o.Accept()
	n, e := b.Input(p, 128)
	if e != nil && e != iox.ErrMore && e != iox.ErrWouldBlock {
		return false, e
	}
	if n != len(p) {
		return false, zws.ErrBufferFull
	}
	if err = o.Advance(n, nil); err != nil {
		return false, err
	}
	return true, nil
}
func (p *pair) pump() error {
	for range 10000 {
		a, b := p.a.Step(p.now, false), p.b.Step(p.now, false)
		x, err := transport(p.client, p.server)
		if err != nil {
			return err
		}
		y, err := transport(p.server, p.client)
		if err != nil {
			return err
		}
		if !x && !y && !a.Ready && !b.Ready {
			return nil
		}
	}
	return zws.ErrTransition
}
func (p *pair) open(t testing.TB) {
	t.Helper()
	if _, err := p.a.Open(p.client, request); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
}

func TestWrappedParentCloseBeforeReuse(t *testing.T) {
	cause := errors.New("parent transport closed")
	for _, role := range []zh2.Role{zh2.ClientRole, zh2.ServerRole} {
		binding, err := wsurex.New(wsurex.Options{Sessions: 1})
		if err != nil {
			t.Fatal(err)
		}
		var calls int
		var received error
		opts, err := binding.Wrap(zh2.Options{OnClose: func(_ *zh2.Conn, err error) {
			calls++
			received = err
		}})
		if err != nil {
			t.Fatal(err)
		}
		parent, err := zh2.NewConn(role, opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := parent.Start(); err != nil {
			t.Fatal(err)
		}
		parent.Revoke(cause)
		if err := parent.Reuse(role); err == nil {
			parent.NotifyClosed()
			t.Errorf("role %v reused parent before notification: calls=%d, cause=%v", role, calls, received)
			continue
		} else if err != zh2.ErrInvalidTransition || calls != 0 || parent.Retired() {
			t.Fatalf("role %v after revocation: reuse=%v, calls=%d, retired=%v", role, err, calls, parent.Retired())
		}
		parent.Abort(nil)
		parent.NotifyClosed()
		parent.NotifyClosed()
		if calls != 1 || received != cause {
			t.Fatalf("role %v: calls=%d, cause=%v", role, calls, received)
		}
		if err := parent.Reuse(role); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTunnelAfterSiblingWithRetainedBody(t *testing.T) {
	for _, receiver := range []string{"client", "server"} {
		t.Run(receiver, func(t *testing.T) {
			var held zh2.DataLoan
			retain := func(_ zh2.StreamRef, chunk zh2.DataChunk, _ bool) {
				var err error
				held, err = chunk.Retain()
				if err != nil {
					t.Fatal(err)
				}
			}
			clientHTTP := zh2.Options{Streams: 1}
			serverHTTP := zh2.Options{Streams: 1, OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
					t.Fatal(err)
				}
				if _, err := s.SendData([]byte("reply"), true); err != nil {
					t.Fatal(err)
				}
			}}
			want := "body"
			if receiver == "client" {
				clientHTTP.OnData = retain
				want = "reply"
			} else {
				serverHTTP.OnData = retain
			}
			var client, server wsurex.Session
			var messages []string
			p := newPairWithParents(t,
				wsurex.Options{OnOpen: func(s wsurex.Session) { client = s }},
				wsurex.Options{Accept: accept, OnOpen: func(s wsurex.Session) { server = s },
					Core: zws.Options{AssemblyBytes: 16, OnMessage: func(_ *zws.Conn, m zws.Message) {
						messages = append(messages, string(m.Payload))
					}}},
				clientHTTP, serverHTTP)
			headers := []zh2.Header{{Name: ":method", Value: "POST"}, {Name: ":scheme", Value: "http"},
				{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
			old, _, err := p.client.Request(headers, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := old.SendData([]byte("body"), true); err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if got := string(held.Bytes()); got != want {
				t.Fatalf("held body %q, want %q", got, want)
			}
			p.open(t)
			if !client.Valid() || !server.Valid() {
				t.Fatal("tunnel did not open with a sibling body still held")
			}
			ticket, err := client.Core().Send(zws.OpBinary, []byte("next"))
			if err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if len(messages) != 1 || messages[0] != "next" || string(held.Bytes()) != want {
				t.Fatalf("messages %q, held %q", messages, held.Bytes())
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if err := held.Return(); err != nil {
				t.Fatal(err)
			}
			if err := held.Return(); err != zh2.ErrStale {
				t.Fatalf("second return = %v", err)
			}
		})
	}
}

func TestBindingBothRolesAndSibling(t *testing.T) {
	var client, server wsurex.Session
	var ca, sa []byte
	siblings := 0
	p := newPair(t, wsurex.Options{Quantum: 1, OnOpen: func(s wsurex.Session) { client = s }, Core: zws.Options{ChunkBytes: 2, OnChunk: func(_ *zws.Conn, c zws.Chunk) { ca = append(ca, c.Data...) }}}, wsurex.Options{Quantum: 1, Accept: accept, OnOpen: func(s wsurex.Session) { server = s }, Core: zws.Options{ChunkBytes: 2, OnChunk: func(_ *zws.Conn, c zws.Chunk) { sa = append(sa, c.Data...) }}}, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		siblings++
		_, _ = s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true)
	}})
	if _, err := p.a.Open(p.client, request); err != nil {
		t.Fatal(err)
	}
	if client.Valid() || server.Valid() {
		t.Fatal("request admission published WS")
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if !client.Valid() || !server.Valid() {
		t.Fatal("opening missing")
	}
	ct, err := client.Core().Send(zws.OpText, []byte("client🌍"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := server.Core().Send(zws.OpText, []byte("server🌍"))
	if err != nil {
		t.Fatal(err)
	}
	if err = p.pump(); err != nil {
		t.Fatal(err)
	}
	if string(ca) != "server🌍" || string(sa) != "client🌍" {
		t.Fatalf("%q %q", ca, sa)
	}
	_ = ct.Return()
	_ = st.Return()
	ordinary := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	if _, _, err = p.client.Request(ordinary, true); err != nil {
		t.Fatal(err)
	}
	if err = client.Core().Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err = p.pump(); err != nil {
		t.Fatal(err)
	}
	if siblings != 1 || p.client.Closed() || p.server.Closed() || client.Valid() || server.Valid() {
		t.Fatalf("siblings %d parents %t %t", siblings, p.client.Closed(), p.server.Closed())
	}
}

func TestSessionCommandsAfterSlotReuse(t *testing.T) {
	var current wsurex.Session
	var messages, pongs []string
	p := newPair(t, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { current = s },
		Core: zws.Options{Commands: 1, OnPong: func(_ *zws.Conn, data []byte) { pongs = append(pongs, string(data)) }}},
		wsurex.Options{Sessions: 1, Accept: accept, Core: zws.Options{AssemblyBytes: 64, MaxMessage: 64,
			OnMessage: func(_ *zws.Conn, m zws.Message) { messages = append(messages, string(m.Payload)) }}}, zh2.Options{})
	p.open(t)
	old, core := current, current.Core()
	if h, ok := p.a.Session(core); !ok || h != old {
		t.Fatal("missing session for the live core")
	}
	if err := old.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.a.Session(core); ok {
		t.Fatal("retired core still resolves to a session")
	}
	p.open(t)
	if old == current || current.Core() != core || !current.Valid() {
		t.Fatal("expected a new session on the same core")
	}
	for _, stale := range []wsurex.Session{old, {}} {
		if stale.Stream() != (zh2.StreamRef{}) || stale.Core() != nil {
			t.Fatal("stale session reached a reused stream or core")
		}
		if ticket, err := stale.Send(zws.OpBinary, []byte("old")); err != zws.ErrStale || ticket != (zws.Ticket{}) {
			t.Fatalf("stale send: %v, %v", ticket, err)
		}
		if ticket, err := stale.Ping(nil); err != zws.ErrStale || ticket != (zws.Ticket{}) {
			t.Fatalf("stale ping: %v, %v", ticket, err)
		}
		if err := stale.Close(zws.CloseNormal, nil, p.now); err != zws.ErrStale {
			t.Fatalf("stale close: %v", err)
		}
	}
	sent, err := current.Send(zws.OpText, []byte("edit"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if result, ok := sent.Observe(); !ok || !result.Done || !result.Released || result.Written != 4 || result.Err != nil {
		t.Fatalf("send result: %+v, %t", result, ok)
	}
	if ticket, err := current.Ping(nil); err != iox.ErrWouldBlock || ticket != (zws.Ticket{}) {
		t.Fatalf("ping while completed ticket holds the slot: %v, %v", ticket, err)
	}
	if err := sent.Return(); err != nil {
		t.Fatal(err)
	}
	ping, err := current.Ping([]byte("new"))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := sent.Observe(); ok || sent.Return() != zws.ErrStale {
		t.Fatal("old ticket reached a new command")
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if err := ping.Return(); err != nil {
		t.Fatal(err)
	}
	if len(messages) != 1 || messages[0] != "edit" || len(pongs) != 1 || pongs[0] != "new" {
		t.Fatalf("peer delivery %q, pong %q", messages, pongs)
	}
}

func TestBindingCallbackAbortIsolatesChild(t *testing.T) {
	for _, role := range []string{"client", "server"} {
		t.Run(role, func(t *testing.T) {
			stop := errors.New("callback abort")
			closes, siblings := 0, 0
			var client, server wsurex.Session
			a := wsurex.Options{OnOpen: func(s wsurex.Session) { client = s }}
			b := wsurex.Options{Accept: accept, OnOpen: func(s wsurex.Session) { server = s }}
			core := zws.Options{
				OnPong: func(c *zws.Conn, _ []byte) { c.Abort(stop) },
				OnClose: func(_ *zws.Conn, err error) {
					closes++
					if err != stop {
						t.Errorf("close error = %v, want %v", err, stop)
					}
				},
			}
			if role == "client" {
				a.Core = core
			} else {
				b.Core = core
			}
			p := newPair(t, a, b, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				siblings++
				if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
					t.Error(err)
				}
			}})
			p.open(t)
			c := client.Core()
			if role == "server" {
				c = server.Core()
			}
			ticket, err := c.Ping([]byte("nonce"))
			if err != nil {
				t.Fatal(err)
			}
			if err = p.pump(); err != nil {
				t.Fatal(err)
			}
			if result, ok := ticket.Observe(); !ok || !result.Done || result.Err != nil {
				t.Fatalf("ping result %+v valid=%t", result, ok)
			}
			if err = ticket.Return(); err != nil {
				t.Fatal(err)
			}
			ordinary := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
			if _, _, err = p.client.Request(ordinary, true); err != nil {
				t.Fatal(err)
			}
			if err = p.pump(); err != nil {
				t.Fatal(err)
			}
			if c.Err() != stop || closes != 1 || client.Valid() || server.Valid() || p.client.Closed() || p.server.Closed() || siblings != 1 {
				t.Fatalf("error=%v closes=%d children=%t/%t parents=%t/%t siblings=%d", c.Err(), closes, client.Valid(), server.Valid(), p.client.Closed(), p.server.Closed(), siblings)
			}
		})
	}
}

func TestBindingBlockedResponseAndOpeningDeadline(t *testing.T) {
	refusal := fmt.Errorf("response capacity: %w", iox.ErrWouldBlock)
	var stream zh2.StreamRef
	var serverErr error
	var accepts, opens, failures int
	p := newPair(t, wsurex.Options{
		OnOpen:      func(wsurex.Session) { opens++ },
		OnOpenError: func(zh2.StreamRef, error) { failures++ },
	}, wsurex.Options{
		Accept: func(r zh2.StreamRef, hs []zh2.Header) (string, error) {
			stream = r
			accepts++
			return accept(r, hs)
		},
		OnOpen:      func(wsurex.Session) { opens++ },
		OnOpenError: func(_ zh2.StreamRef, err error) { serverErr = err },
	}, zh2.Options{Check: func(e zh2.Event) error {
		if e.Frontier == zh2.SendHeadersFrontier && e.Headers[0].Value == "200" {
			return refusal
		}
		return nil
	}})
	p.open(t)
	if opens != 0 || failures != 0 || accepts != 1 {
		t.Fatalf("waiting for response capacity: accepts=%d opens=%d failures=%d", accepts, opens, failures)
	}
	due := p.now.Add(5 * time.Second)
	if s := p.b.Step(p.now, false); s.Ready || !s.Deadline.Equal(due) {
		t.Fatalf("blocked service %+v", s)
	}
	// A policy can keep the response pending after capacity returns.
	refusal = fmt.Errorf("response policy: %w", iox.ErrMore)
	p.now = p.now.Add(time.Second)
	if s := p.b.Step(p.now, false); s.Ready || !s.Deadline.Equal(due) || serverErr != nil {
		t.Fatalf("pending response %+v, opening error %v", s, serverErr)
	}
	informational, err := stream.SendConnectResponse("103", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if stream.Tunnel() || opens != 0 || failures != 0 || accepts != 1 {
		t.Fatalf("after 103: tunnel=%v accepts=%d opens=%d failures=%d", stream.Tunnel(), accepts, opens, failures)
	}
	if _, live := informational.Observe(); live {
		t.Fatal("ordinary HTTP completion hook did not return the informational response ticket")
	}
	refusal = nil
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if opens != 2 || failures != 0 || accepts != 1 {
		t.Fatalf("after final response: accepts=%d opens=%d failures=%d", accepts, opens, failures)
	}
	refusal = iox.ErrMore
	if _, err := p.a.Open(p.client, request); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	due = p.b.Step(p.now, false).Deadline
	if want := p.now.Add(5 * time.Second); !due.Equal(want) {
		t.Fatalf("opening deadline %v want %v", due, want)
	}
	p.now = due
	p.b.Step(p.now, false)
	if serverErr != zws.ErrDeadline {
		t.Fatalf("opening error at deadline = %v", serverErr)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if failures != 1 || accepts != 2 || opens != 2 {
		t.Fatalf("after deadline: accepts=%d opens=%d failures=%d", accepts, opens, failures)
	}
}

func TestBindingResponseAdmissionFailure(t *testing.T) {
	denied := errors.New("response denied")
	var refusal error = denied
	var opens, serverFailures, clientFailures int
	p := newPair(t, wsurex.Options{
		Sessions:    1,
		OnOpen:      func(wsurex.Session) { opens++ },
		OnOpenError: func(zh2.StreamRef, error) { clientFailures++ },
	}, wsurex.Options{
		Sessions: 1,
		Accept:   accept,
		OnOpen:   func(wsurex.Session) { opens++ },
		OnOpenError: func(_ zh2.StreamRef, err error) {
			if err != denied {
				t.Fatalf("server opening error = %v", err)
			}
			serverFailures++
		},
	}, zh2.Options{Check: func(e zh2.Event) error {
		if e.Frontier == zh2.SendHeadersFrontier {
			return refusal
		}
		return nil
	}})
	p.open(t)
	if opens != 0 || serverFailures != 1 || clientFailures != 1 {
		t.Fatalf("after refusal: opens=%d server failures=%d client failures=%d", opens, serverFailures, clientFailures)
	}
	refusal = nil
	p.open(t)
	if opens != 2 || serverFailures != 1 || clientFailures != 1 {
		t.Fatalf("after reuse: opens=%d server failures=%d client failures=%d", opens, serverFailures, clientFailures)
	}
}

func TestBindingInvalidOpeningAndPassThrough(t *testing.T) {
	for _, response := range [][]zh2.Header{
		{{Name: ":status", Value: "403"}},
		{{Name: ":status", Value: "200"}, {Name: "sec-websocket-protocol", Value: "unoffered"}},
		{{Name: ":status", Value: "200"}, {Name: "sec-websocket-protocol", Value: ""}},
		{{Name: ":status", Value: "200"}, {Name: "sec-websocket-extensions", Value: "permessage-deflate"}},
	} {
		opens, failures := 0, 0
		b, err := wsurex.New(wsopts(wsurex.Options{OnOpen: func(wsurex.Session) { opens++ }, OnOpenError: func(zh2.StreamRef, error) { failures++ }}))
		if err != nil {
			t.Fatal(err)
		}
		o, _ := b.Wrap(zh2.Options{OnComplete: returnTicket})
		c, _ := zh2.NewConn(zh2.ClientRole, o)
		s, _ := zh2.NewConn(zh2.ServerRole, zh2.Options{EnableConnect: true, OnComplete: returnTicket, OnHeaders: func(r zh2.StreamRef, _ []zh2.Header, _ bool) { _, _ = r.SendHeaders(response, false) }})
		_ = c.Start()
		_ = s.Start()
		for range 10 {
			_, _ = transport(c, s)
			_, _ = transport(s, c)
		}
		if _, err = b.Open(c, request); err != nil {
			t.Fatal(err)
		}
		for range 10 {
			b.Step(time.Unix(1, 0), false)
			_, _ = transport(c, s)
			_, _ = transport(s, c)
		}
		if opens != 0 || failures != 1 {
			t.Fatalf("opens %d failures %d", opens, failures)
		}
	}
	failed := 0
	p := newPair(t, wsurex.Options{OnOpenError: func(zh2.StreamRef, error) { failed++ }}, wsurex.Options{}, zh2.Options{})
	p.open(t)
	if failed != 1 {
		t.Fatal("nil accept must reject")
	}
	bad := append([]zh2.Header(nil), request...)
	bad[5].Value = "12"
	if _, err := p.a.Open(p.client, bad); err != wsurex.ErrOpening {
		t.Fatal(err)
	}
}

func TestBindingWriteBudgetFitsDefaultParent(t *testing.T) {
	var server wsurex.Session
	received := 0
	p := newPair(t,
		wsurex.Options{Core: zws.Options{OnChunk: func(_ *zws.Conn, c zws.Chunk) { received += len(c.Data) }}},
		wsurex.Options{Accept: accept, WriteBytes: 1 << 20, Core: zws.Options{SendBytes: 1 << 17}, OnOpen: func(s wsurex.Session) { server = s }},
		zh2.Options{})
	p.open(t)
	payload := make([]byte, 70000)
	ticket, err := server.Core().Send(zws.OpBinary, payload)
	if err != nil {
		t.Fatal(err)
	}
	if err = p.pump(); err != nil {
		t.Fatal(err)
	}
	result, ok := ticket.Observe()
	if !ok || !result.Done || result.Err != nil || received != len(payload) {
		t.Fatalf("result %+v received %d", result, received)
	}
	_ = ticket.Return()
}

func TestBindingOutputPacking(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		limit, wireSize, commands, frames int
	}{
		{"align-boundaries", 24576, 49153, 3, 4},
		{"use-full-commands", 24576, 49152, 2, 4},
		{"aligned-limit", 32768, 49153, 2, 4},
		{"small-limit", 8192, 24577, 4, 4},
	} {
		for _, role := range []zws.Role{zws.ClientRole, zws.ServerRole} {
			t.Run(tc.name+"/"+strconv.Itoa(int(role)), func(t *testing.T) {
				// Both payloads use the 16-bit WS length form.
				header := 4
				if role == zws.ClientRole {
					header += 4
				}
				payload := make([]byte, tc.wireSize-header)
				for i := range payload {
					payload[i] = byte(i % 251)
				}
				var sender wsurex.Session
				published := 0
				tx := wsurex.Options{Sessions: 1, Accept: accept, WriteBytes: tc.limit,
					Core: zws.Options{SendBytes: len(payload)}, OnOpen: func(s wsurex.Session) { sender = s }}
				rx := wsurex.Options{Sessions: 1, Accept: accept, Core: zws.Options{AssemblyBytes: len(payload),
					OnMessage: func(_ *zws.Conn, m zws.Message) {
						published++
						if m.Opcode != zws.OpBinary || !bytes.Equal(m.Payload, payload) {
							t.Fatal("incorrect assembled message")
						}
					}}}
				client, server := tx, rx
				if role == zws.ServerRole {
					client, server = rx, tx
				}
				p := newPair(t, client, server, zh2.Options{})
				p.open(t)
				src, dst, writer := p.client, p.server, p.a
				if role == zws.ServerRole {
					src, dst, writer = p.server, p.client, p.b
				}
				ticket, err := sender.Core().Send(zws.OpBinary, payload)
				if err != nil {
					t.Fatal(err)
				}
				commands, frames, total := 0, 0, 0
				// One writer step admits at most one lower command for this session.
				// Drain its actual H2 records before allowing the next admission.
				for steps := 0; steps <= tc.commands; steps++ {
					writer.Step(p.now, false)
					group := 0
					for {
						out, err := src.NextOutput()
						if err == iox.ErrWouldBlock {
							break
						}
						if err != nil {
							t.Fatal(err)
						}
						frame, _, err := zh2.ParseFrame(out.Bytes())
						if err != nil {
							t.Fatal(err)
						}
						if frame.Type == zh2.FrameData {
							frames++
							group += len(frame.Payload)
						}
						if moved, err := transport(src, dst); err != nil || !moved {
							t.Fatalf("transfer %t, error %v", moved, err)
						}
					}
					if group > tc.limit {
						t.Fatalf("admitted %d bytes with limit %d", group, tc.limit)
					}
					if group > 0 {
						commands++
						total += group
					}
				}
				result, ok := ticket.Observe()
				if commands != tc.commands || frames != tc.frames || total != tc.wireSize {
					t.Fatalf("got %d commands, %d DATA frames, %d bytes", commands, frames, total)
				}
				if !ok || !result.Done || !result.Released || result.Err != nil || result.Written != len(payload) ||
					result.WireWritten != tc.wireSize || published != 1 {
					t.Fatalf("result %+v, published %d", result, published)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestBindingCloseUnderFlowPressure(t *testing.T) {
	var client, server wsurex.Session
	p := newPair(t, wsurex.Options{OnOpen: func(s wsurex.Session) { client = s }}, wsurex.Options{Accept: accept, OnOpen: func(s wsurex.Session) { server = s }, CloseTimeout: time.Second}, zh2.Options{})
	p.open(t)
	// Reduce the peer stream send window to zero with SETTINGS, independently
	// of WS output. It may become negative after prior output, as HTTP/2 permits.
	var setting [15]byte
	zh2.EncodeFrame(setting[:], zh2.FrameSettings, 0, 0, []byte{0, 4, 0, 0, 0, 0})
	if _, err := p.server.Input(setting[:], 8); err != nil {
		t.Fatal(err)
	}
	ack, err := p.server.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	frame, _, err := zh2.ParseFrame(ack.Bytes())
	if err != nil || frame.Type != zh2.FrameSettings || !frame.HasFlag(zh2.FlagACK) {
		t.Fatal("missing injected SETTINGS acknowledgment")
	}
	_ = ack.Accept()
	_ = ack.Advance(len(ack.Bytes()), nil)
	if err := server.Core().Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if state := p.b.Step(p.now, false); state.Ready {
		t.Fatal("credit wait spins")
	}
	if !client.Valid() || !server.Valid() {
		t.Fatal("close admission completed handshake")
	}
	p.now = p.now.Add(2 * time.Second)
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if client.Valid() || server.Valid() || p.server.Closed() {
		t.Fatal("deadline failed child isolation")
	}
}

func TestBindingPeerCloseRetiresPendingPong(t *testing.T) {
	for _, role := range []string{"client", "server"} {
		t.Run(role, func(t *testing.T) {
			var client, server wsurex.Session
			closes := 0
			core := zws.Options{OnClose: func(_ *zws.Conn, err error) {
				closes++
				if err != nil {
					t.Error(err)
				}
			}}
			p := newPair(t,
				wsurex.Options{Core: core, OnOpen: func(s wsurex.Session) { client = s }},
				wsurex.Options{Core: core, Accept: accept, OnOpen: func(s wsurex.Session) { server = s }},
				zh2.Options{})
			p.open(t)
			b, h2, s := p.a, p.client, client
			if role == "server" {
				b, h2, s = p.b, p.server, server
			}
			c, stream := s.Core(), s.Stream()
			var frames []zh2.Frame
			// Complete local transport output without giving the peer an automatic
			// response path. Its Close and END_STREAM are supplied separately below.
			drain := func() {
				t.Helper()
				for range 32 {
					state := b.Step(p.now, false)
					progress := false
					for {
						out, err := h2.NextOutput()
						if err == iox.ErrWouldBlock {
							break
						}
						if err != nil {
							t.Fatal(err)
						}
						if ready, err := out.Ready(); err != nil || !ready {
							t.Fatalf("output readiness=%t err=%v", ready, err)
						}
						frame, _, err := zh2.ParseFrame(out.Bytes())
						if err != nil {
							t.Fatal(err)
						}
						if frame.Type == zh2.FrameRSTStream {
							t.Fatal("close handshake reset the H2 stream")
						}
						if frame.Type == zh2.FrameData {
							frame.Payload = bytes.Clone(frame.Payload)
							frames = append(frames, frame)
						}
						if err = out.Advance(len(out.Bytes()), nil); err != nil {
							t.Fatal(err)
						}
						progress = true
					}
					if !progress && !state.Ready {
						return
					}
				}
				t.Fatal("binding did not quiesce")
			}
			if err := c.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			drain()
			if len(frames) != 1 || frames[0].HasFlag(zh2.FlagEndStream) {
				t.Fatal("local Close ended the tunnel before peer Close")
			}
			var payload [32]byte
			masked := role == "server"
			n := zws.EncodeFrame(payload[:], true, zws.OpPing, masked, [4]byte{1, 2, 3, 4}, []byte("pending"))
			n += zws.EncodeFrame(payload[n:], true, zws.OpClose, masked, [4]byte{4, 3, 2, 1}, nil)
			var wire [41]byte
			n = zh2.EncodeFrame(wire[:], zh2.FrameData, 0, stream.ID(), payload[:n])
			if used, err := h2.Input(wire[:n], 128); err != nil || used != n {
				t.Fatalf("input=(%d,%v), want (%d,nil)", used, err, n)
			}
			drain()
			if len(frames) != 2 || !frames[1].HasFlag(zh2.FlagEndStream) || len(frames[1].Payload) != 0 {
				t.Fatal("expected one ordered EOF after local Close")
			}
			if closes != 0 || c.Phase() != zws.WsPhaseClosing || c.Err() != nil {
				t.Fatalf("closed before peer EOF: closes=%d phase=%v err=%v", closes, c.Phase(), c.Err())
			}
			n = zh2.EncodeFrame(wire[:], zh2.FrameData, zh2.FlagEndStream, stream.ID(), nil)
			if used, err := h2.Input(wire[:n], 128); err != nil || used != n {
				t.Fatalf("EOF input=(%d,%v), want (%d,nil)", used, err, n)
			}
			drain()
			if closes != 1 || !c.Retired() || c.Err() != nil || h2.Closed() {
				t.Fatalf("closes=%d retired=%t err=%v parent closed=%t", closes, c.Retired(), c.Err(), h2.Closed())
			}
		})
	}
}

func TestBindingParentFailureRetainsTicket(t *testing.T) {
	var server wsurex.Session
	closes := 0
	p := newPair(t, wsurex.Options{}, wsurex.Options{Accept: accept, OnOpen: func(s wsurex.Session) { server = s }, Core: zws.Options{OnClose: func(*zws.Conn, error) { closes++ }}}, zh2.Options{})
	p.open(t)
	c := server.Core()
	ticket, err := c.Send(zws.OpBinary, []byte("held"))
	if err != nil {
		t.Fatal(err)
	}
	p.b.Step(p.now, false)
	p.server.Abort(zh2.ErrClosed)
	p.server.NotifyClosed()
	p.b.Step(p.now, false)
	if closes != 1 || c.Retired() {
		t.Fatal("completion lost held ticket")
	}
	if r, ok := ticket.Observe(); !ok || !r.Done || r.Err == nil {
		t.Fatalf("%+v %t", r, ok)
	}
	if state := p.b.Step(p.now, true); state.Ready || state.Retired {
		t.Fatalf("held return state %+v", state)
	}
	_ = ticket.Return()
	if state := p.b.Step(p.now, true); !state.Retired {
		t.Fatal(state)
	}
}

func TestBindingProvisionedAllocations(t *testing.T) {
	t.Run("single", func(t *testing.T) { testBindingAllocations(t, 1) })
	t.Run("indexed", func(t *testing.T) { testBindingAllocations(t, 65) })
}

func testBindingAllocations(t *testing.T, slots int) {
	var a, b wsurex.Session
	messages := 0
	client, server := provisionSessions(slots), provisionSessions(slots)
	// Exercise ErrMore on both the borrowed DATA and the retained suffix.
	server.Quantum, server.Core.ChunkBytes = 1, 1
	server.Core.OnChunk = func(_ *zws.Conn, c zws.Chunk) {
		if c.End {
			messages++
		}
	}
	client.OnOpen = func(s wsurex.Session) { a = s }
	client.Core.Wake = func() {}
	server.Accept = accept
	server.OnOpen = func(s wsurex.Session) { b = s }
	p := newPair(t, client, server, zh2.Options{})
	payload := []byte("hello")
	run := func() {
		if _, e := p.a.Open(p.client, request); e != nil {
			panic(e)
		}
		if e := p.pump(); e != nil {
			panic(e)
		}
		if h, ok := p.b.Session(b.Core()); !ok || h != b {
			panic("lost session after opening")
		}
		if slots == 1 {
			// Include registration and delivery of the session capacity wake.
			if _, e := p.a.Open(p.client, request); e != iox.ErrWouldBlock {
				panic("expected a full session table")
			}
		}
		t, e := a.Send(zws.OpText, payload)
		if e != nil {
			panic(e)
		}
		if e = p.pump(); e != nil {
			panic(e)
		}
		_ = t.Return()
		_ = b.Close(zws.CloseNormal, nil, p.now.Add(time.Second))
		if e = p.pump(); e != nil {
			panic(e)
		}
	}
	if first, reused := testalloc.Count(run); first != 0 || reused != 0 {
		t.Fatalf("binding allocations on first use = %d, across %d reuses = %d", first, testalloc.Reuses, reused)
	}
	if want := 1 + testalloc.Reuses; messages != want {
		t.Fatalf("messages = %d, want %d", messages, want)
	}
}

func TestBindingInputBudgetIsPerStream(t *testing.T) {
	var clients, servers []wsurex.Session
	var received string
	p := newPair(t, wsurex.Options{
		Sessions: 2, OnOpen: func(s wsurex.Session) { clients = append(clients, s) },
		Core: zws.Options{OnComplete: func(tk zws.Ticket) {
			if err := tk.Return(); err != nil {
				t.Fatal(err)
			}
		}},
	}, wsurex.Options{
		Sessions: 2, Accept: accept, InputBytes: 6, Quantum: 1,
		OnOpen: func(s wsurex.Session) { servers = append(servers, s) },
		Core: zws.Options{AssemblyBytes: 8, OnMessage: func(_ *zws.Conn, m zws.Message) {
			received += string(m.Payload)
		}},
	}, zh2.Options{})
	p.open(t)
	p.open(t)
	core := servers[0].Core()
	// One step reads the first two header bytes. The four-byte mask and
	// payload share the six remaining bytes of input storage.
	for i, payload := range []string{"abc", "ok"} {
		if _, err := clients[i].Send(zws.OpBinary, []byte(payload)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if core.Err() != zws.ErrBufferFull || clients[0].Valid() || servers[0].Valid() || received != "ok" {
		t.Fatalf("terminal %v, client %v, server %v, messages %q", core.Err(), clients[0].Valid(), servers[0].Valid(), received)
	}
	if !clients[1].Valid() || !servers[1].Valid() {
		t.Fatal("unrelated tunnel lost its input budget")
	}
}

func TestBindingCopiesInputSuffix(t *testing.T) {
	var stream zh2.StreamRef
	var received []byte
	p := newPair(t, wsurex.Options{OnOpen: func(s wsurex.Session) { stream = s.Stream() }},
		wsurex.Options{Accept: accept, Quantum: 1, InputBytes: 10, Core: zws.Options{ChunkBytes: 1, OnChunk: func(_ *zws.Conn, c zws.Chunk) { received = append(received, c.Data...) }}}, zh2.Options{})
	p.open(t)
	var wire [32]byte
	n := zws.EncodeFrame(wire[:], true, zws.OpText, true, [4]byte{1, 2, 3, 4}, []byte("suffix"))
	if _, err := stream.SendData(wire[:n], false); err != nil {
		t.Fatal(err)
	}
	if moved, err := transport(p.client, p.server); err != nil || !moved {
		t.Fatalf("DATA transfer %t %v", moved, err)
	}
	// Reuse H2's parser block before the WS driver consumes its retained suffix.
	var ping [17]byte
	zh2.EncodeFrame(ping[:], zh2.FramePing, 0, 0, []byte("12345678"))
	if _, err := p.server.Input(ping[:], 8); err != nil {
		t.Fatal(err)
	}
	// Free the key at the head and append a second frame prefix. All four
	// bytes fit in the live capacity, but the original tail is full.
	p.b.Step(p.now, false)
	m := zws.EncodeFrame(wire[:], true, zws.OpText, true, [4]byte{4, 3, 2, 1}, []byte("ok"))
	if _, err := stream.SendData(wire[:4], false); err != nil {
		t.Fatal(err)
	}
	if moved, err := transport(p.client, p.server); err != nil || !moved {
		t.Fatalf("prefix transfer %t %v", moved, err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.SendData(wire[4:m], false); err != nil {
		t.Fatal(err)
	}
	clear(wire[:])
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(received, []byte("suffixok")) {
		t.Fatal(string(received))
	}
}

// Refill exactly the bytes consumed by each parser step. Moving the
// storage boundary must not split the second frame's header or payload,
// spend another step, or apply END_STREAM before Close.
func TestBindingWrappedInput(t *testing.T) {
	var wire [30]byte
	for i, body := range []string{"abcdef", "ghijkl"} {
		zws.EncodeFrame(wire[i*12:], true, zws.OpBinary, true, [4]byte{1, 2, 3, byte(i)}, []byte(body))
	}
	zws.EncodeFrame(wire[24:], true, zws.OpClose, true, [4]byte{4, 3, 2, 1}, nil)
	for capacity := 11; capacity <= 27; capacity++ {
		t.Run(strconv.Itoa(capacity), func(t *testing.T) {
			var stream zh2.StreamRef
			var server wsurex.Session
			onOpen := func(s wsurex.Session) { server = s }
			var got []string
			var closed bool
			p := newPair(t, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { stream = s.Stream() }},
				wsurex.Options{Sessions: 1, Accept: accept, Quantum: 1, InputBytes: capacity, OnOpen: onOpen, Core: zws.Options{
					Check: func(e zws.Event) error {
						if !e.Chunk.Begin || !e.Chunk.End || len(e.Chunk.Data) != 6 {
							return zws.ErrProtocolViolation
						}
						return nil
					},
					OnChunk:     func(_ *zws.Conn, x zws.Chunk) { got = append(got, string(x.Data)) },
					OnPeerClose: func(_ *zws.Conn, _ uint16, _ []byte) { got = append(got, "close") },
					OnClose: func(_ *zws.Conn, err error) {
						if err != nil || closed {
							t.Fatalf("unexpected close: %v", err)
						}
						closed = true
					},
				}}, zh2.Options{})
			p.open(t)
			left := wire[:]
			send := func(n int) {
				if len(left) == 0 {
					return
				}
				n = min(n, len(left))
				if _, err := stream.SendData(left[:n], n == len(left)); err != nil {
					t.Fatal(err)
				}
				left = left[n:]
				if moved, err := transport(p.client, p.server); !moved || err != nil {
					t.Fatalf("DATA transfer %t %v", moved, err)
				}
				if len(left) == 0 && !server.Valid() {
					t.Fatal("END_STREAM revoked the session before its buffered Close")
				}
			}
			send(capacity + 2) // The first callback consumes the base header.
			for i, n := range []int{4, 6, 2, 4, 6, 2, 4} {
				if state := p.b.Step(p.now, false); state.Ready != (i < 6) {
					t.Fatalf("step %d ready=%t, events %q", i, state.Ready, got)
				}
				send(n)
			}
			if len(got) != 3 || got[0] != "abcdef" || got[1] != "ghijkl" || got[2] != "close" {
				t.Fatalf("events %q", got)
			}
			// HTTP/2 can return flow credit ahead of the response Close.
			for {
				moved, err := transport(p.server, p.client)
				if err != nil {
					t.Fatal(err)
				}
				if !moved {
					break
				}
			}
			p.b.Step(p.now, false)
			if !closed {
				t.Fatal("missing ordered end")
			}
		})
	}
}

// Keep 64 KiB pending while the owner consumes and replaces one masked frame
// per visit. Include both HTTP/2 directions so credit is returned as usual.
func BenchmarkRetainedInput(b *testing.B) {
	var stream zh2.StreamRef
	var received, sent int
	p := newPair(b, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { stream = s.Stream() }},
		wsurex.Options{Sessions: 1, Accept: accept, Quantum: 3, Core: zws.Options{
			OnChunk: func(_ *zws.Conn, c zws.Chunk) {
				if !c.Begin || !c.End || len(c.Data) != 58 || c.Data[0] != byte(received) {
					b.Fatalf("frame %d out of order", received)
				}
				received++
			},
		}}, zh2.Options{})
	p.open(b)
	var block [256 * 64]byte
	for i := range 256 {
		var payload [58]byte
		payload[0] = byte(i)
		zws.EncodeFrame(block[64*i:], true, zws.OpBinary, true, [4]byte{1, 2, 3, byte(i)}, payload[:])
	}
	send := func(data []byte) {
		if _, err := stream.SendData(data, false); err != nil {
			b.Fatal(err)
		}
		sent += len(data) / 64
		if moved, err := transport(p.client, p.server); err != nil || !moved {
			b.Fatal("DATA", err)
		}
		for {
			moved, err := transport(p.server, p.client)
			if err != nil {
				b.Fatal(err)
			}
			if !moved {
				break
			}
		}
	}
	for range 4 {
		send(block[:])
	}
	send(block[:64])
	b.ReportAllocs()
	b.SetBytes(58)
	for b.Loop() {
		if !p.b.Step(p.now, false).Ready || sent-received != 1023 {
			b.Fatal("unexpected backlog")
		}
		i := (sent % 256) * 64
		send(block[i : i+64])
	}
	if err := p.pump(); err != nil || sent != received {
		b.Fatalf("delivered %d of %d: %v", received, sent, err)
	}
}

// BenchmarkDeferredInput drains one H2 loan through a one-byte WS quantum.
// It includes admission, credit service and the complete validated payload.
func BenchmarkDeferredInput(b *testing.B) {
	for _, size := range []int{4096, 16000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			var stream zh2.StreamRef
			received := 0
			p := newPair(b, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { stream = s.Stream() }},
				wsurex.Options{Sessions: 1, Accept: accept, Quantum: 1, Core: zws.Options{ChunkBytes: 1, OnChunk: func(_ *zws.Conn, c zws.Chunk) { received += len(c.Data) }}}, zh2.Options{})
			p.open(b)
			payload := bytes.Repeat([]byte{42}, size)
			wire := make([]byte, zws.FrameSize(size, true))
			zws.EncodeFrame(wire, true, zws.OpBinary, true, [4]byte{1, 2, 3, 4}, payload)
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				received = 0
				if _, err := stream.SendData(wire, false); err != nil {
					b.Fatal(err)
				}
				if ok, err := transport(p.client, p.server); err != nil || !ok {
					b.Fatalf("DATA %t %v", ok, err)
				}
				for s := p.b.Step(p.now, false); s.Ready; s = p.b.Step(p.now, false) {
				}
				if received != size {
					b.Fatalf("received %d, want %d", received, size)
				}
				if err := p.pump(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
