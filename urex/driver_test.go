// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"errors"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/internal/testalloc"
	wsurex "code.hybscloud.com/zws/urex"
)

// Three continuously ready senders share one parent command. Each burst
// reuses the same queue storage after all commands settle.
func TestSessionCommandRotation(t *testing.T) {
	var sessions [3]wsurex.Session
	var tickets [3]zws.Ticket
	var opened, completed int
	payload := []byte{42}
	send := func(i int) {
		var err error
		tickets[i], err = sessions[i].Send(zws.OpBinary, payload)
		if err != nil {
			panic(err)
		}
	}
	const rounds = 4
	p := newPairWithParents(t, wsurex.Options{
		Sessions: len(sessions),
		OnOpen: func(s wsurex.Session) {
			sessions[opened] = s
			opened++
		},
		Core: zws.Options{Commands: 1, OnComplete: func(tk zws.Ticket) {
			i := completed % len(sessions)
			if r, ok := tk.Observe(); !ok || tk != tickets[i] || r.Err != nil || tk.Return() != nil {
				t.Fatalf("completion %d, expected sender %d, result %+v", completed, i, r)
			}
			completed++
			if completed <= (rounds-1)*len(sessions) {
				send(i)
			}
		}},
	}, wsurex.Options{Sessions: len(sessions), Accept: accept}, zh2.Options{Commands: 1}, zh2.Options{})
	for range sessions {
		p.open(t)
	}
	run := func() {
		completed = 0
		for i := range sessions {
			send(i)
		}
		if err := p.pump(); err != nil || completed != rounds*len(sessions) {
			t.Fatalf("completed %d, error %v", completed, err)
		}
	}
	if first, reused := testalloc.Count(run); first != 0 || reused != 0 {
		t.Fatalf("command rotation allocations on first use = %d, across %d reuses = %d", first, testalloc.Reuses, reused)
	}
}

// Refill the same sender from its completion callback while a sibling needs
// the parent's only command slot. Each tick transfers one record per direction.
func TestSessionSiblingCloseAdmission(t *testing.T) {
	const burst = 48
	const timeout = 24 * time.Millisecond
	for _, tc := range []struct {
		name           string
		commands, busy int
		peer, pause    bool
	}{
		{"first", 1, 0, false, false},
		{"second", 1, 1, false, false},
		{"two-commands", 2, 0, false, false},
		{"paused", 1, 0, false, true},
		{"peer", 1, 0, true, false},
		{"peer-paused", 1, 0, true, true},
		{"peer-two-commands", 2, 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var clients, servers []wsurex.Session
			var sender wsurex.Session
			var tick, completed, received, peerCloses int
			send := func() {
				if _, err := sender.Send(zws.OpBinary, []byte{42}); err != nil {
					t.Fatal(err)
				}
			}
			client := wsurex.Options{
				Sessions: 2, CloseTimeout: timeout,
				OnOpen: func(s wsurex.Session) { clients = append(clients, s) },
				Core: zws.Options{Commands: 1, OnComplete: func(tk zws.Ticket) {
					r, ok := tk.Observe()
					if !ok || !r.Done || r.Err != nil || r.Written != 1 || tk.Return() != nil {
						t.Fatal("sender completion", r)
					}
					completed++
					if completed < burst {
						send()
					}
				}},
			}
			server := wsurex.Options{
				Sessions: 2, Accept: accept,
				OnOpen: func(s wsurex.Session) { servers = append(servers, s) },
				Core: zws.Options{
					AssemblyBytes: 8,
					OnMessage:     func(*zws.Conn, zws.Message) { received++ },
					OnPeerClose:   func(*zws.Conn, uint16, []byte) { peerCloses++ },
				},
			}
			p := newPairWithParents(t, client, server, zh2.Options{Commands: tc.commands, Check: func(e zh2.Event) error {
				if tc.pause && tick >= 2 && tick < 10 && e.Frontier == zh2.SendDataFrontier && e.Stream == sender.Stream() {
					return iox.ErrWouldBlock
				}
				return nil
			}}, zh2.Options{})
			p.open(t)
			p.open(t)
			if len(clients) != 2 || len(servers) != 2 {
				t.Fatal("missing session")
			}
			sender = clients[tc.busy]
			sibling := clients[1-tc.busy]
			observer := sibling.Core()
			if tc.peer {
				sibling = servers[1-tc.busy]
			}
			send()
			if err := sibling.Close(zws.CloseNormal, nil, p.now.Add(timeout)); err != nil {
				t.Fatal(err)
			}
			for tick = 1; tick <= 64; tick++ {
				p.now = p.now.Add(time.Millisecond)
				if tc.pause && tick == 10 {
					p.a.Wake()
				}
				p.a.Step(p.now, false)
				p.b.Step(p.now, false)
				if _, err := transport(p.client, p.server); err != nil {
					t.Fatal(err)
				}
				if _, err := transport(p.server, p.client); err != nil {
					t.Fatal(err)
				}
			}
			if completed != burst || received != burst {
				t.Fatalf("completed %d received %d", completed, received)
			}
			if !observer.Retired() || observer.Err() != nil || peerCloses != 1 {
				t.Fatalf("sibling retired %t, result %v, peer closes %d", observer.Retired(), observer.Err(), peerCloses)
			}
		})
	}
}

func TestSessionPendingResponseAdmission(t *testing.T) {
	var sender wsurex.Session
	var accepted, opened, sent, atOpen int
	send := func() {
		if _, err := sender.Send(zws.OpBinary, []byte{1}); err != nil {
			t.Fatal(err)
		}
	}
	p := newPair(t, wsurex.Options{Sessions: 2}, wsurex.Options{
		Sessions: 2,
		Accept: func(r zh2.StreamRef, h []zh2.Header) (string, error) {
			accepted++
			return accept(r, h)
		},
		OnOpen: func(s wsurex.Session) {
			opened++
			if opened == 1 {
				sender = s
			} else {
				atOpen = sent
			}
		},
		Core: zws.Options{Commands: 1, OnComplete: func(tk zws.Ticket) {
			if r, ok := tk.Observe(); !ok || r.Err != nil || tk.Return() != nil {
				t.Fatal("sender completion", r)
			}
			sent++
			if sent < 8 {
				send()
			}
		}},
	}, zh2.Options{Commands: 1})
	p.open(t)
	send()
	p.b.Step(p.now, false)
	if _, err := p.a.Open(p.client, request); err != nil {
		t.Fatal(err)
	}
	if ok, err := transport(p.client, p.server); err != nil || !ok || accepted != 2 || opened != 1 {
		t.Fatalf("pending response needed, accepted %d opened %d err %v", accepted, opened, err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if accepted != 2 || opened != 2 || sent != 8 || atOpen < 1 || atOpen > 2 {
		t.Fatalf("accepted %d opened %d after %d of %d messages", accepted, opened, atOpen, sent)
	}
}

func TestSessionResponseWake(t *testing.T) {
	for _, action := range []string{"idle", "send"} {
		t.Run(action, func(t *testing.T) {
			var allow bool
			var opened, received int
			var reply zws.Ticket
			p := newPair(t, wsurex.Options{Sessions: 1,
				Core: zws.Options{AssemblyBytes: 8, OnMessage: func(*zws.Conn, zws.Message) { received++ }},
			}, wsurex.Options{Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) {
				opened++
				if action == "send" {
					var err error
					reply, err = s.Send(zws.OpText, []byte("hello"))
					if err != nil {
						t.Fatal(err)
					}
				}
			}}, zh2.Options{Commands: 2, Check: func(e zh2.Event) error {
				if !allow && e.Frontier == zh2.SendHeadersFrontier {
					return iox.ErrWouldBlock
				}
				return nil
			}})
			if _, err := p.a.Open(p.client, request); err != nil {
				t.Fatal(err)
			}
			flushParent(t, p.client, p.server)
			if state := p.b.Step(p.now, false); state.Ready || state.Deadline.IsZero() || opened != 0 {
				t.Fatal("blocked response", state, opened)
			}
			allow = true
			state := p.b.Step(p.now, false)
			if state.Ready != (action == "send") || !state.Deadline.IsZero() || opened != 1 {
				t.Fatal("response admission", state, opened)
			}
			// Even with room for DATA, the response used this visit's command.
			flushParent(t, p.server, p.client)
			p.a.Step(p.now, false)
			if received != 0 {
				t.Fatal("sent DATA during response admission")
			}
			if next := p.b.Step(p.now, false); next.Ready {
				t.Fatal("repeated wake", next)
			}
			if action == "idle" {
				return
			}
			flushParent(t, p.server, p.client)
			p.a.Step(p.now, false)
			p.b.Step(p.now, false)
			if err := reply.Return(); err != nil || received != 1 || opened != 1 {
				t.Fatal("reply", err, received, opened)
			}
		})
	}
}

func TestSessionResponseCloseTimeout(t *testing.T) {
	const limit = 2 * time.Second
	var first wsurex.Session
	var opens, closes int
	var cause error
	p := newPair(t, wsurex.Options{Sessions: 2}, wsurex.Options{
		Sessions: 2, Accept: accept, CloseTimeout: limit,
		OnOpen: func(s wsurex.Session) {
			opens++
			if opens == 1 {
				first = s
			} else if err := s.Close(zws.CloseNormal, nil, time.Time{}); err != nil {
				t.Fatal(err)
			}
		},
		Core: zws.Options{OnClose: func(_ *zws.Conn, err error) { closes++; cause = err }},
	}, zh2.Options{Commands: 1})
	for range 2 {
		if _, err := p.a.Open(p.client, request); err != nil {
			t.Fatal(err)
		}
	}
	flushParent(t, p.client, p.server)
	if state := p.b.Step(p.now, false); state.Ready || opens != 1 {
		t.Fatal("first response still holds the command", state, opens)
	}
	flushParent(t, p.server, p.client)
	due := p.now.Add(limit)
	if state := p.b.Step(p.now, false); !state.Ready || !state.Deadline.Equal(due) || opens != 2 {
		t.Fatal("Close from OnOpen", state, opens)
	}
	// The response still holds the command. A later turn cannot extend Close.
	next := p.b.Step(p.now.Add(time.Second), false)
	if next.Ready || !next.Deadline.Equal(due) || closes != 0 {
		t.Fatal("close deadline", next)
	}
	p.b.Step(due, false)
	if cause != zws.ErrDeadline || closes != 1 || opens != 2 || !first.Valid() {
		t.Fatal("timeout", cause, closes, opens, first.Valid())
	}
}

func TestSessionWaitingCommandFailure(t *testing.T) {
	var client wsurex.Session
	var gate error = iox.ErrWouldBlock
	p := newPairWithParents(t, wsurex.Options{
		Sessions: 2, OnOpen: func(s wsurex.Session) { client = s },
	}, wsurex.Options{Sessions: 2, Accept: accept}, zh2.Options{
		Check: func(e zh2.Event) error {
			if e.Frontier == zh2.SendDataFrontier {
				return gate
			}
			return nil
		},
	}, zh2.Options{})
	p.open(t)
	old, core := client, client.Core()
	tk, err := client.Send(zws.OpBinary, []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	if state := p.a.Step(p.now, false); state.Ready {
		t.Fatal("blocked command scheduled itself")
	}
	if r, ok := tk.Observe(); !ok || r.Done {
		t.Fatal("lost waiting command", r)
	}
	gate = errors.New("write refused")
	p.a.Wake()
	if err := p.pump(); err != nil || core.Err() != gate || old.Valid() {
		t.Fatal("failed retry", err, core.Err())
	}
	if r, ok := tk.Observe(); !ok || !r.Done || !r.Released || r.Err != gate || r.WireWritten != 0 || r.Written != 0 || tk.Return() != nil {
		t.Fatal("unsettled command", r)
	}
	gate = nil
	p.a.Step(p.now, false)
	p.open(t)
	if old.Valid() || !client.Valid() || client.Core() != core {
		t.Fatal("waiter survived slot reuse")
	}
}

func TestSessionDataRefusalAfterPrefix(t *testing.T) {
	var server wsurex.Session
	var gate error
	var completed int
	p := newPair(t, wsurex.Options{}, wsurex.Options{
		Sessions: 1, WriteBytes: 4, Accept: accept,
		OnOpen: func(s wsurex.Session) { server = s },
		Core:   zws.Options{OnComplete: func(zws.Ticket) { completed++ }},
	}, zh2.Options{Check: func(e zh2.Event) error {
		if e.Frontier == zh2.SendDataFrontier {
			return gate
		}
		return nil
	}})
	p.open(t)
	core := server.Core()
	sent, err := server.Send(zws.OpText, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	queued, err := server.Ping(nil)
	if err != nil {
		t.Fatal(err)
	}
	// The first DATA carries the frame header and "he". Refuse only "llo".
	p.b.Step(p.now, false)
	gate = errors.New("suffix refused")
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if core.Err() != gate || completed != 2 || core.Retired() {
		t.Fatal("close", core.Err(), completed, core.Retired())
	}
	want := zws.Result{Done: true, Released: true, WireWritten: 4, Written: 2, Err: gate}
	if r, ok := sent.Observe(); !ok || r != want || sent.Return() != nil {
		t.Fatal("partial write", r)
	}
	want = zws.Result{Done: true, Released: true, Err: zws.ErrClosed}
	if r, ok := queued.Observe(); !ok || r != want || queued.Return() != nil || !core.Retired() {
		t.Fatal("queued ping", r)
	}
}

func TestSessionTerminalWriteSignal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cause   error
		written int
	}{
		{"partial", iox.ErrMore, 4},
		{"complete", errors.Join(errors.New("parent closed"), iox.ErrWouldBlock), 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var server wsurex.Session
			p := newPair(t, wsurex.Options{}, wsurex.Options{
				Sessions: 1, Accept: accept,
				OnOpen: func(s wsurex.Session) { server = s },
			}, zh2.Options{})
			p.open(t)
			core := server.Core()
			sent, err := server.Send(zws.OpText, []byte("hello"))
			if err != nil {
				t.Fatal(err)
			}
			p.b.Step(p.now, false)
			out, err := p.server.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if ready, err := out.Ready(); !ready || err != nil {
				t.Fatal("ready", ready, err)
			}
			if err := out.Accept(); err != nil {
				t.Fatal(err)
			}
			// The parent closes while the transport still holds the DATA.
			p.server.Abort(tc.cause)
			p.server.NotifyClosed()
			p.b.Step(p.now, false)
			if r, ok := sent.Observe(); !ok || r.Done || core.Err() != zws.ErrAbnormal {
				t.Fatal("before release", r, core.Err())
			}
			if err := out.Advance(zh2.FrameSize(tc.written), nil); err != tc.cause {
				t.Fatal("parent write", err)
			}
			p.b.Step(p.now, false)
			want := zws.Result{Done: true, Released: true, WireWritten: tc.written, Written: tc.written - 2, Err: tc.cause}
			if r, ok := sent.Observe(); !ok || r != want || core.Err() != zws.ErrAbnormal {
				t.Fatalf("after release: got %+v, want %+v, connection error %v", r, want, core.Err())
			}
			if err := sent.Return(); err != nil {
				t.Fatal(err)
			}
			if state := p.b.Step(p.now, true); !state.Retired || !core.Retired() {
				t.Fatal("retire", state)
			}
		})
	}
}

func TestSessionAutomaticControlMask(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		close bool
	}{
		{"pong", zws.ErrClosed, false},
		{"close", zws.ErrClosed, true},
		{"ordinary", errors.New("mask unavailable"), false},
		{"wrapped", errors.Join(zws.ErrClosed), false},
		{"retry", iox.ErrWouldBlock, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var client, server wsurex.Session
			var attempts, closed, pongs int
			var resumed bool
			var result error
			p := newPair(t, wsurex.Options{
				Sessions: 1, OnOpen: func(s wsurex.Session) { client = s },
				Core: zws.Options{
					Mask: func() ([4]byte, error) {
						attempts++
						if !resumed {
							return [4]byte{}, tc.cause
						}
						return entropy()
					},
					OnClose: func(_ *zws.Conn, err error) { closed++; result = err },
				},
			}, wsurex.Options{
				Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { server = s },
				Core: zws.Options{OnPong: func(*zws.Conn, []byte) { pongs++ }},
			}, zh2.Options{})
			p.open(t)
			if !client.Valid() || !server.Valid() {
				t.Fatal("opening")
			}
			var ping zws.Ticket
			var err error
			if tc.close {
				err = server.Close(zws.CloseNormal, nil, p.now.Add(time.Second))
			} else {
				ping, err = server.Ping([]byte("q"))
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = p.pump(); err != nil {
				t.Fatal(err)
			}
			if !tc.close && ping.Return() != nil {
				t.Fatal("pending ping")
			}
			if tc.cause == iox.ErrWouldBlock {
				if attempts == 0 || pongs != 0 || !client.Valid() || closed != 0 {
					t.Fatal("lost pending Pong")
				}
				// Entropy became available. The manual owner schedules the retry.
				before := attempts
				resumed = true
				p.a.Step(p.now, false)
				if attempts != before+1 {
					t.Fatal("expected one mask attempt on the next manual turn")
				}
				if err = p.pump(); err != nil || pongs != 1 || closed != 0 {
					t.Fatal("missed retry", err)
				}
				return
			}
			if attempts != 1 || closed != 1 || result != tc.cause || client.Valid() {
				t.Fatalf("attempts %d closes %d result %v live %t", attempts, closed, result, client.Valid())
			}
		})
	}
}

// Move a complete HTTP/2 burst without stepping either WebSocket owner.
func flushParent(t *testing.T, src, dst *zh2.Conn) {
	t.Helper()
	for range 16 {
		sent, err := transport(src, dst)
		if err != nil {
			t.Fatal(err)
		}
		if !sent {
			return
		}
	}
	t.Fatal("pending parent output")
}

func TestSessionEarlyInputEnd(t *testing.T) {
	var client, server wsurex.Session
	var cause error
	var closes int
	p := newPair(t, wsurex.Options{
		Sessions: 2, OnOpen: func(s wsurex.Session) { client = s },
		Core: zws.Options{OnClose: func(_ *zws.Conn, err error) { closes++; cause = err }},
	}, wsurex.Options{Sessions: 2, Accept: accept, OnOpen: func(s wsurex.Session) { server = s }}, zh2.Options{})
	p.open(t)
	sibling := client
	p.open(t)
	core := client.Core()
	if got := string(client.Subprotocol()); got != "chat" {
		t.Fatalf("negotiated %q, want chat", got)
	}
	// The last DATA carries a complete message but no WebSocket Close.
	if _, err := server.Stream().SendData([]byte{0x82, 1, 'x'}, true); err != nil {
		t.Fatal(err)
	}
	flushParent(t, p.server, p.client)
	if got, ok := p.a.Session(core); ok || got != client || client.Valid() {
		t.Error("unexpected session lookup after early END_STREAM", got, ok)
	}
	if client.Core() != nil || client.Stream() != (zh2.StreamRef{}) || client.Subprotocol() != nil {
		t.Error("session still accessible after early END_STREAM")
	}
	if closes != 0 {
		t.Error("OnClose ran before the WebSocket driver's turn")
	}
	if tk, err := client.Ping(nil); err != zws.ErrStale || tk != (zws.Ticket{}) {
		t.Error("late Ping", tk, err)
	}
	// A new deadline must not replace the abnormal end already observed.
	deadline := p.now.Add(time.Millisecond)
	if err := client.Close(zws.CloseNormal, nil, deadline); err != zws.ErrStale {
		t.Error("late Close", err)
	}
	p.a.Step(deadline, false)
	if closes != 1 || cause != zws.ErrAbnormal || !sibling.Valid() {
		t.Fatalf("closes %d, cause %v, sibling live %t", closes, cause, sibling.Valid())
	}
}

func TestSessionEarlyInputEndKeepsWrite(t *testing.T) {
	var client, server wsurex.Session
	var order string
	p := newPair(t, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { client = s }}, wsurex.Options{
		Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { server = s },
		Core: zws.Options{
			OnComplete: func(tk zws.Ticket) {
				want := zws.Result{Done: true, Released: true, Written: 2, WireWritten: 4}
				if r, ok := tk.Observe(); !ok || r != want {
					t.Fatal("prior write", r)
				}
				if err := tk.Return(); err != nil {
					t.Fatal(err)
				}
				order += "write "
				if next, err := server.Send(zws.OpText, []byte("next")); err != zws.ErrStale || next != (zws.Ticket{}) {
					t.Fatal("send from completion", next, err)
				}
			},
			OnClose: func(_ *zws.Conn, err error) {
				if err != zws.ErrAbnormal {
					t.Fatal("close cause", err)
				}
				order += "close"
			},
		},
	}, zh2.Options{})
	p.open(t)
	if _, err := server.Send(zws.OpText, []byte("ok")); err != nil {
		t.Fatal(err)
	}
	p.b.Step(p.now, false)
	flushParent(t, p.server, p.client)
	// The peer ends its output before the server collects the successful write.
	if _, err := client.Stream().SendData(nil, true); err != nil {
		t.Fatal(err)
	}
	flushParent(t, p.client, p.server)
	if order != "" {
		t.Fatal("callbacks before collection", order)
	}
	p.b.Step(p.now, false)
	if order != "write close" {
		t.Fatal("callback order", order)
	}
}

func TestSessionOrderlyParentEnd(t *testing.T) {
	for _, order := range []string{"service-first", "parent-first", "notify-first", "reuse-before-service", "stop-after-eof"} {
		t.Run(order, func(t *testing.T) {
			var c, s wsurex.Session
			var closed int
			var clientErr, serverErr error
			p := newPair(t, wsurex.Options{Sessions: 1, OnOpen: func(v wsurex.Session) { c = v }, Core: zws.Options{
				OnClose: func(_ *zws.Conn, e error) { closed++; clientErr = e },
			}}, wsurex.Options{Sessions: 1, Accept: accept, OnOpen: func(v wsurex.Session) { s = v }, Core: zws.Options{
				OnClose: func(_ *zws.Conn, e error) { closed++; serverErr = e },
			}}, zh2.Options{})
			p.open(t)
			if !s.Valid() || !c.Valid() {
				t.Fatal("open")
			}
			cc, sc := c.Core(), s.Core()
			if err := c.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			step := func() {
				p.a.Step(p.now, false)
				p.b.Step(p.now, false)
			}
			// Leave the client's final DATA ticket and the server's ordered end
			// for the next owner turn, after both Close frames crossed the wire.
			step()
			flushParent(t, p.client, p.server)
			step()
			flushParent(t, p.server, p.client)
			if !c.Valid() || cc.Phase() != zws.WsPhaseClosing {
				t.Fatal("peer Close with END_STREAM revoked the client before its final DATA")
			}
			if tk, err := c.Send(zws.OpText, nil); err != zws.ErrClosed || tk != (zws.Ticket{}) {
				t.Fatalf("Send during close returned ticket %t, error %v", tk != (zws.Ticket{}), err)
			}
			if tk, err := c.Ping(nil); err != zws.ErrClosed || tk != (zws.Ticket{}) {
				t.Fatalf("Ping during close returned ticket %t, error %v", tk != (zws.Ticket{}), err)
			}
			step()
			flushParent(t, p.client, p.server)
			if closed != 0 || cc.Phase() != zws.WsPhaseClosing || sc.Phase() != zws.WsPhaseClosing {
				t.Fatal("unexpected close before final ticket and EOF", closed, cc.Phase(), sc.Phase())
			}
			if err := p.client.Drain(p.now.Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if err := p.server.Drain(p.now.Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			flushParent(t, p.client, p.server)
			flushParent(t, p.server, p.client)
			if !p.client.Drained() || !p.server.Drained() {
				t.Fatal("incomplete drain")
			}
			if order == "service-first" {
				step()
			}
			p.client.InputEnd()
			p.server.InputEnd()
			if !p.client.Closed() || !p.server.Closed() || p.client.Err() != nil || p.server.Err() != nil {
				t.Fatal("parent shutdown failed", p.client.Err(), p.server.Err())
			}
			if order == "notify-first" || order == "reuse-before-service" {
				p.client.NotifyClosed()
				p.server.NotifyClosed()
			}
			if c.Valid() || s.Valid() {
				t.Fatal("parent EOF left a valid handle")
			}
			if order == "reuse-before-service" {
				// The server has no outstanding ticket. Its parent can be
				// reused and fail again before the child consumes its EOF.
				if err := p.server.Reuse(zh2.ServerRole); err != nil {
					t.Fatal(err)
				}
				if err := p.server.Start(); err != nil {
					t.Fatal(err)
				}
				p.server.Abort(zh2.ErrClosed)
				p.server.NotifyClosed()
			}
			if order == "stop-after-eof" {
				p.a.Step(p.now, true)
				p.b.Step(p.now, true)
			} else {
				step()
			}
			p.client.NotifyClosed()
			p.server.NotifyClosed()
			step()
			if closed != 2 || clientErr != nil || serverErr != nil || !cc.Retired() || !sc.Retired() {
				t.Fatalf("WS results %v/%v, closes %d, retired %t/%t", clientErr, serverErr, closed, cc.Retired(), sc.Retired())
			}
		})
	}
}

// A peer can have Pong frames in flight after its Close. The end marker
// follows the entire suffix, even when the parent has already shut down.
func TestSessionBufferedParentEnd(t *testing.T) {
	for _, tc := range []struct {
		name      string
		last      []byte
		wantPongs int
		want      error
	}{
		{"complete", []byte{0x8a, 0}, 3, nil},
		{"short-header", []byte{0x8a}, 2, zws.ErrAbnormal},
		{"data-after-close", []byte{0x82, 0}, 2, zws.ErrProtocolViolation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var client wsurex.Session
			var pongs, closes int
			var result error
			p := newPair(t, wsurex.Options{
				Sessions: 1, Quantum: 1, OnOpen: func(s wsurex.Session) { client = s },
				Core: zws.Options{
					OnPong:  func(*zws.Conn, []byte) { pongs++ },
					OnClose: func(_ *zws.Conn, err error) { closes++; result = err },
				},
			}, wsurex.Options{Sessions: 1, Accept: accept}, zh2.Options{})
			p.open(t)
			id, core := client.Stream().ID(), client.Core()
			if err := client.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			p.a.Step(p.now, false)
			flushParent(t, p.client, p.server)
			// One empty Close and two Pongs precede the last header.
			payload := append([]byte{0x88, 0, 0x8a, 0, 0x8a, 0}, tc.last...)
			var wire [17]byte
			n := zh2.EncodeFrame(wire[:], zh2.FrameData, zh2.FlagEndStream, id, payload)
			if used, err := p.client.Input(wire[:n], 128); used != n || err != nil {
				t.Fatal("peer end", used, err)
			}
			p.a.Step(p.now, false)
			flushParent(t, p.client, p.server)
			p.client.InputEnd()
			p.client.NotifyClosed()
			if !p.client.Closed() || p.client.Err() != nil || closes != 0 || pongs != 1 {
				t.Fatal("parent EOF", p.client.Err(), closes, pongs)
			}
			if state := p.a.Step(p.now, false); !state.Ready || pongs != 2 || closes != 0 {
				t.Fatal("missing suffix", state, pongs, closes)
			}
			if state := p.a.Step(p.now, false); state.Ready || result != tc.want || closes != 1 || !core.Retired() || pongs != tc.wantPongs {
				t.Fatal("ordered end", state, result, closes, core.Retired(), pongs)
			}
		})
	}
}

// The parent can revoke admission with a nil cause before the peer ever
// replies. The child still needs its own close handshake and ordered end.
func TestSessionIncompleteParentEnd(t *testing.T) {
	var client wsurex.Session
	var closes int
	p := newPair(t, wsurex.Options{
		Sessions: 1,
		OnOpen:   func(s wsurex.Session) { client = s },
		Core:     zws.Options{OnClose: func(*zws.Conn, error) { closes++ }},
	}, wsurex.Options{Sessions: 1, Accept: accept}, zh2.Options{})
	p.open(t)
	core := client.Core()
	if err := client.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	p.client.Abort(nil)
	p.client.NotifyClosed()
	p.a.Step(p.now, false)
	if p.client.Err() != nil || core.Err() != zws.ErrAbnormal || closes != 1 || !core.Retired() {
		t.Fatal("incomplete handshake", p.client.Err(), core.Err(), closes, core.Retired())
	}
}

func TestSessionParentScope(t *testing.T) {
	for _, cause := range []string{"child-reset", "parent-failure"} {
		t.Run(cause, func(t *testing.T) {
			var clients []wsurex.Session
			p := newPair(t, wsurex.Options{
				Sessions: 2,
				OnOpen:   func(v wsurex.Session) { clients = append(clients, v) },
			}, wsurex.Options{Sessions: 2, Accept: accept}, zh2.Options{})
			p.open(t)
			p.open(t)
			ordinary, _, err := p.client.Request([]zh2.Header{
				{Name: ":method", Value: "GET"},
				{Name: ":scheme", Value: "http"},
				{Name: ":authority", Value: "localhost"},
				{Name: ":path", Value: "/info"},
			}, true)
			if err != nil {
				t.Fatal(err)
			}
			if err = p.pump(); err != nil || !ordinary.Valid() || len(clients) != 2 || !clients[0].Valid() || !clients[1].Valid() {
				t.Fatal("setup", err)
			}
			if cause == "child-reset" {
				if err = clients[0].Stream().Reset(zh2.ErrCodeCancel); err != nil {
					t.Fatal(err)
				}
				if err = p.pump(); err != nil {
					t.Fatal(err)
				}
			} else {
				p.client.Abort(zh2.ErrClosed)
				p.client.NotifyClosed()
				p.a.Step(p.now, false)
			}
			isolated := cause == "child-reset"
			if clients[0].Valid() || clients[1].Valid() != isolated || ordinary.Valid() != isolated {
				t.Fatal("unexpected lifetime")
			}
		})
	}
}

// BenchmarkSiblingBurst includes three complete messages and their ticket
// returns. A single command forces the tunnels to take turns on the parent.
func BenchmarkSiblingBurst(b *testing.B) {
	for _, tc := range []struct {
		name            string
		slots, commands int
	}{
		{"contended", 3, 1},
		{"uncontended", 3, 3},
		{"sparse", 32, 1},
		{"sparse-4096", 4096, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var sessions [3]wsurex.Session
			var opened, completed, received int
			payload := []byte{1}
			client, server := provisionSessions(tc.slots), provisionSessions(tc.slots)
			client.OnOpen = func(s wsurex.Session) {
				sessions[opened] = s
				opened++
			}
			client.Core.OnComplete = func(tk zws.Ticket) {
				r, ok := tk.Observe()
				if !ok || !r.Done || r.Err != nil || r.Written != 1 || tk.Return() != nil {
					b.Fatal("invalid completion", r)
				}
				completed++
			}
			server.Accept = accept
			server.Core.AssemblyBytes = 64
			server.Core.OnMessage = func(*zws.Conn, zws.Message) { received++ }
			p := newPairWithParents(b, client, server, zh2.Options{Commands: tc.commands}, zh2.Options{})
			for range sessions {
				p.open(b)
			}
			b.ReportAllocs()
			for b.Loop() {
				completed, received = 0, 0
				for _, s := range sessions {
					if _, err := s.Send(zws.OpBinary, payload); err != nil {
						b.Fatal(err)
					}
				}
				if err := p.pump(); err != nil || completed != len(sessions) || received != len(sessions) {
					b.Fatal(completed, received, err)
				}
			}
		})
	}
}

// The last buffered byte can make a sibling runnable without leaving any
// input, timer or parent output to wake a manual owner.
func TestSessionSiblingWake(t *testing.T) {
	for _, action := range []string{"send", "close", "abort"} {
		for target, order := range []string{"visited", "pending"} {
			t.Run(action+"/"+order, func(t *testing.T) {
				var clients, servers []wsurex.Session
				var reply zws.Ticket
				var deadline time.Time
				var callbacks, received int
				p := newPair(t, wsurex.Options{
					Sessions: 2,
					OnOpen:   func(s wsurex.Session) { clients = append(clients, s) },
					Core:     zws.Options{AssemblyBytes: 8, OnMessage: func(*zws.Conn, zws.Message) { received++ }},
				}, wsurex.Options{
					Sessions: 2, Accept: accept, Quantum: 2,
					OnOpen: func(s wsurex.Session) { servers = append(servers, s) },
					Core: zws.Options{AssemblyBytes: 8, OnMessage: func(*zws.Conn, zws.Message) {
						callbacks++
						s := servers[target]
						var err error
						switch action {
						case "send":
							reply, err = s.Send(zws.OpBinary, []byte("a"))
						case "close":
							err = s.Close(zws.CloseNormal, nil, deadline)
						case "abort":
							s.Core().Abort(zws.ErrDeadline)
						}
						if err != nil {
							t.Fatal(err)
						}
					}},
				}, zh2.Options{})
				p.open(t)
				p.open(t)
				deadline = p.now.Add(time.Second)
				sender := 1 - target
				tk, err := clients[sender].Send(zws.OpBinary, []byte("b"))
				if err != nil {
					t.Fatal(err)
				}
				p.a.Step(p.now, false)
				flushParent(t, p.client, p.server)
				p.a.Step(p.now, false)
				flushParent(t, p.server, p.client)
				if err := tk.Return(); err != nil || callbacks != 0 {
					t.Fatal("expected a buffered message", err, callbacks)
				}

				state := p.b.Step(p.now, false)
				if callbacks != 1 || state.Ready != (target == 0) {
					t.Fatal("unexpected service request", callbacks, state)
				}
				if state.Ready {
					if sent, err := transport(p.server, p.client); sent || err != nil {
						t.Fatal("sibling was visited twice", sent, err)
					}
					state = p.b.Step(p.now, false)
				}
				if state.Ready || action == "close" && !state.Deadline.Equal(deadline) {
					t.Fatal("unexpected state after service", state)
				}
				if sent, err := transport(p.server, p.client); !sent || err != nil {
					t.Fatal("missing sibling output", sent, err)
				}
				if err := p.pump(); err != nil {
					t.Fatal(err)
				}
				if action == "send" {
					if err := reply.Return(); err != nil || received != 1 {
						t.Fatal("reply", err, received)
					}
				} else if clients[target].Valid() || servers[target].Valid() {
					t.Fatal("target survived shutdown")
				}
				if !clients[sender].Valid() || !servers[sender].Valid() || p.b.Step(p.now, false).Ready {
					t.Fatal("sender should remain open and idle")
				}
			})
		}
	}
}

// The first write completion cancels a sibling's queued DATA while the
// binding is collecting results. Only an earlier slot needs another turn.
func TestSessionResetDuringCollection(t *testing.T) {
	for target, name := range []string{"earlier", "later"} {
		t.Run(name, func(t *testing.T) {
			var sessions []wsurex.Session
			var trigger zws.Ticket
			p := newPair(t, wsurex.Options{
				Sessions: 2, OnOpen: func(s wsurex.Session) { sessions = append(sessions, s) },
				Core: zws.Options{OnComplete: func(tk zws.Ticket) {
					if tk == trigger {
						if err := sessions[target].Stream().Reset(zh2.ErrCodeCancel); err != nil {
							t.Fatal(err)
						}
					}
				}},
			}, wsurex.Options{Sessions: 2, Accept: accept}, zh2.Options{})
			p.open(t)
			p.open(t)
			sender := sessions[1-target]
			var err error
			trigger, err = sender.Send(zws.OpBinary, []byte{1})
			if err != nil {
				t.Fatal(err)
			}
			p.a.Step(p.now, false)
			canceled, err := sessions[target].Send(zws.OpBinary, []byte{2})
			if err != nil {
				t.Fatal(err)
			}
			p.a.Step(p.now, false)
			if sent, err := transport(p.client, p.server); !sent || err != nil {
				t.Fatalf("first write: sent %v, error %v", sent, err)
			}
			state := p.a.Step(p.now, false)
			if state.Ready != (target == 0) || trigger.Return() != nil {
				t.Fatalf("after reset: %+v", state)
			}
			if state.Ready && p.a.Step(p.now, false).Ready {
				t.Fatal("collection scheduled another turn")
			}
			r, ok := canceled.Observe()
			if !ok || !r.Done || !r.Released || r.Written != 0 || r.Err != zh2.ErrStreamReset || canceled.Return() != nil {
				t.Fatalf("canceled DATA: %+v, live %v", r, ok)
			}
			if err := p.pump(); err != nil || !sender.Valid() || sessions[target].Valid() {
				t.Fatalf("reset affected the wrong session: %v", err)
			}
		})
	}
}

func TestSessionSiblingAbort(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fromMessage bool
		target      int
	}{
		{"completion/first", false, 0}, {"completion/last", false, 1},
		{"message/first", true, 0}, {"message/last", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var clients, servers []wsurex.Session
			cause := errors.New("subscription withdrawn")
			p := newPair(t, wsurex.Options{
				Sessions: 2,
				OnOpen:   func(s wsurex.Session) { clients = append(clients, s) },
				Core: zws.Options{OnComplete: func(tk zws.Ticket) {
					if err := tk.Return(); err != nil {
						t.Fatal(err)
					}
					if !tc.fromMessage {
						clients[tc.target].Core().Abort(cause)
					}
				}},
			}, wsurex.Options{
				Sessions: 2, Accept: accept, Quantum: 1,
				OnOpen: func(s wsurex.Session) { servers = append(servers, s) },
				Core: zws.Options{AssemblyBytes: 8, OnMessage: func(*zws.Conn, zws.Message) {
					if tc.fromMessage {
						servers[tc.target].Core().Abort(cause)
					}
				}},
			}, zh2.Options{})
			p.open(t)
			p.open(t)
			target := clients[tc.target]
			if tc.fromMessage {
				target = servers[tc.target]
			}
			parent, core := target.Stream(), target.Core()
			sender := 1 - tc.target
			if _, err := clients[sender].Send(zws.OpBinary, []byte("ok")); err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if core.Err() != cause || !core.Retired() || parent.Valid() || clients[tc.target].Valid() || servers[tc.target].Valid() {
				t.Fatalf("cause %v, retired %v, stream %v, client %v, server %v", core.Err(), core.Retired(), parent.Valid(), clients[tc.target].Valid(), servers[tc.target].Valid())
			}
			if !clients[sender].Valid() || !servers[sender].Valid() {
				t.Fatal("sender lost its tunnel")
			}
		})
	}
}

func TestSessionAbortDuringCancellation(t *testing.T) {
	var clients, servers []wsurex.Session
	var target *zws.Conn
	var canceled, closed, received int
	p := newPair(t, wsurex.Options{
		Sessions: 2,
		OnOpen:   func(s wsurex.Session) { clients = append(clients, s) },
		Core: zws.Options{AssemblyBytes: 8, OnMessage: func(c *zws.Conn, _ zws.Message) {
			if c != clients[1].Core() {
				t.Fatal("canceled send reached its peer")
			}
			received++
		}},
	}, wsurex.Options{
		Sessions: 2, Accept: accept,
		OnOpen: func(s wsurex.Session) { servers = append(servers, s) },
		Core: zws.Options{
			Commands: 2,
			OnComplete: func(ticket zws.Ticket) {
				r, ok := ticket.Observe()
				if !ok || !r.Done || r.Err != nil && r.Err != zws.ErrClosed {
					t.Fatalf("unexpected ticket %+v, live %t", r, ok)
				}
				if r.Err == zws.ErrClosed {
					target.Abort(zws.ErrDeadline)
					canceled++
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
			},
			OnClose: func(c *zws.Conn, err error) {
				if c != target || err != zws.ErrDeadline || canceled != 2 || !c.Retired() {
					t.Fatalf("closed after %d cancellations, cause %v, retired %t", canceled, err, c.Retired())
				}
				closed++
			},
		},
	}, zh2.Options{})
	p.open(t)
	p.open(t)
	target = servers[0].Core()
	for _, s := range []wsurex.Session{servers[0], servers[1], servers[0]} {
		if _, err := s.Send(zws.OpBinary, []byte("ok")); err != nil {
			t.Fatal(err)
		}
	}
	if err := servers[0].Close(zws.CloseNormal, nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if closed != 1 || received != 1 || clients[0].Valid() || !clients[1].Valid() {
		t.Fatalf("closed %d, delivered %d, live tunnels %t/%t", closed, received, clients[0].Valid(), clients[1].Valid())
	}
	p.open(t)
	if len(servers) != 3 || servers[2].Core() != target || servers[0].Valid() || !servers[1].Valid() {
		t.Fatal("reopening reused the wrong session or disturbed its sibling")
	}
}

func TestSessionAbortWithHeldResult(t *testing.T) {
	var clients, servers []wsurex.Session
	p := newPair(t, wsurex.Options{
		Sessions: 2, OnOpen: func(s wsurex.Session) { clients = append(clients, s) },
	}, wsurex.Options{
		Sessions: 2, Accept: accept, Quantum: 1,
		OnOpen: func(s wsurex.Session) { servers = append(servers, s) },
		Core: zws.Options{AssemblyBytes: 8, OnMessage: func(*zws.Conn, zws.Message) {
			servers[1].Core().Abort(zws.ErrDeadline)
		}},
	}, zh2.Options{})
	p.open(t)
	p.open(t)
	target := servers[1]
	core, stream := target.Core(), target.Stream()
	held, err := target.Send(zws.OpBinary, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	trigger, err := clients[0].Send(zws.OpBinary, []byte("stop"))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if trigger.Return() != nil || stream.Valid() || clients[1].Valid() || core.Err() != zws.ErrDeadline || core.Retired() {
		t.Fatal("parent reset must precede return of the held application ticket")
	}
	if r, ok := held.Observe(); !ok || !r.Done || r.Written != 5 || r.Err != nil || held.Return() != nil {
		t.Fatalf("lost completed result %+v, live %v", r, ok)
	}
	p.open(t)
	if len(servers) != 3 || servers[2].Core() != core || target.Valid() || !servers[0].Valid() {
		t.Fatal("unexpected session after return and reuse")
	}
}
