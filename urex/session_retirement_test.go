// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/cove"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/takt"
	"code.hybscloud.com/tempo"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

func TestSessionParentLoss(t *testing.T) {
	for _, phase := range []string{"queued", "exposed"} {
		t.Run(phase, func(t *testing.T) {
			var server wsurex.Session
			var tk zws.Ticket
			var b *wsurex.Binding
			var order string
			p := newPair(t, wsurex.Options{}, wsurex.Options{
				Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { server = s },
				Core: zws.Options{Commands: 1,
					OnComplete: func(done zws.Ticket) {
						if done != tk {
							t.Fatal("misrouted ticket")
						}
						r, ok := done.Observe()
						if !ok || !r.Done || r.Err == nil {
							t.Fatal("terminal result", r)
						}
						order += "T"
					},
					OnClose: func(c *zws.Conn, err error) {
						if _, ok := b.Session(c); ok || server.Valid() || err == nil {
							t.Fatal("unexpected live handle or nil error")
						}
						order += "C"
					},
				},
			}, zh2.Options{})
			b = p.b
			p.open(t)
			var err error
			tk, err = server.Send(zws.OpBinary, []byte("held"))
			if err != nil {
				t.Fatal(err)
			}
			want := "TC"
			if phase == "exposed" {
				b.Step(p.now, false)
				want = "CT"
			}
			p.server.Abort(zh2.ErrClosed)
			p.server.NotifyClosed()
			b.Step(p.now, false)
			if order != want || b.Step(p.now, true).Retired {
				t.Fatal(order, "held ticket must delay retirement")
			}
			if err := tk.Return(); err != nil {
				t.Fatal(err)
			}
			if _, ok := tk.Observe(); ok || !b.Step(p.now, true).Retired || order != want {
				t.Fatal("retirement", order)
			}
		})
	}
}

// This profile orders observations on the owner. The caller sees one
// decision. A late receipt can only supply a separate recovery record.
type arrival struct {
	id      byte
	receipt editReply
	stop    string
	written bool
}
type decision struct {
	key    byte
	answer editReply
	stop   string
	late   editReply
}

func (d decision) Step(e arrival) decision {
	if d.key != e.id || d.answer.id != 0 {
		return d
	}
	if d.stop != "" {
		if d.late.id == 0 && e.receipt.id == d.key {
			d.late = e.receipt
		}
		return d
	}
	if e.stop != "" {
		d.stop = e.stop
	} else if e.receipt.id == d.key {
		d.answer = e.receipt
	}
	return d
}
func (d decision) Observe() decision { return d }

type localWrite bool

func (w localWrite) Step(e arrival) localWrite { return w || localWrite(e.written) }
func (w localWrite) Observe() bool             { return bool(w) }

type requestWait struct {
	session wsurex.Session
	ticket  zws.Ticket
	k       *kont.Suspension[editReply]
	history tempo.Product[localWrite, decision, arrival, bool, decision]
}

func (w *requestWait) start(t *testing.T, delta byte) {
	t.Helper()
	_, k := takt.Step(editRole(edit{17, delta}))
	allow := cove.ExprAtom(func(x bool) bool { return x })
	v, ok := cove.CheckSuspensionExpr(true, k, allow)
	if !ok {
		t.Fatal("guard")
	}
	req := v.Op().(sess.Send[edit]).Value
	tk, err := w.session.Send(zws.OpBinary, []byte{req.id, req.delta})
	if err != nil {
		t.Fatal(err)
	}
	w.ticket = tk
	w.history = tempo.Both(localWrite(false), decision{key: req.id})
	_, recv := v.Resume(struct{}{})
	w.k = recv.Suspension
}

func (w *requestWait) take(t *testing.T) decision {
	t.Helper()
	p := w.history.Observe()
	if !p.Left || w.ticket != (zws.Ticket{}) || w.k == nil {
		t.Fatal("unexpected fixture state")
	}
	k := w.k
	w.k = nil
	if p.Right.stop != "" {
		k.Discard()
	} else {
		if p.Right.answer.id == 0 {
			t.Fatal("missing decision")
		}
		if _, ok := k.Op().(sess.Recv[editReply]); !ok {
			t.Fatal("not a receive")
		}
		_, end := k.Resume(p.Right.answer)
		if _, ok := end.Op().(sess.Close); !ok {
			t.Fatal("not local end")
		}
		got, rest := end.Resume(struct{}{})
		if rest != nil || got != p.Right.answer {
			t.Fatal("bad delivery")
		}
	}
	if _, _, ok := k.TryResume(editReply{}); ok {
		t.Fatal("second delivery")
	}
	return p.Right
}

func TestSessionDelayedResult(t *testing.T) {
	for _, mode := range []string{"receipt-first", "cancel-first", "close-only"} {
		t.Run(mode, func(t *testing.T) {
			var waits [2]requestWait
			var server wsurex.Session
			var bind *wsurex.Binding
			var openings, closes, applied, returns int
			var owed editReply
			collect := func(tk zws.Ticket) {
				r, ok := tk.Observe()
				if !ok || !r.Done || r.Err != nil || r.Written != 2 || tk.Return() != nil {
					t.Fatal("write", r)
				}
				returns++
			}
			p := newPair(t, wsurex.Options{Sessions: 1,
				OnOpen: func(s wsurex.Session) { waits[openings].session = s; openings++ },
				Core: zws.Options{Commands: 1, AssemblyBytes: 16,
					OnComplete: func(tk zws.Ticket) {
						for i := range waits {
							w := &waits[i]
							if w.ticket == tk {
								collect(tk)
								w.ticket = zws.Ticket{}
								w.history = w.history.Step(arrival{id: 17, written: true})
								return
							}
						}
						t.Fatal("unknown ticket")
					},
					OnMessage: func(c *zws.Conn, m zws.Message) {
						s, ok := bind.Session(c)
						if !ok || len(m.Payload) != 2 || m.Opcode != zws.OpBinary {
							t.Fatal("invalid receipt")
						}
						for i := range waits {
							w := &waits[i]
							if w.session == s {
								v := editReply{m.Payload[0], m.Payload[1]}
								w.history = w.history.Step(arrival{id: v.id, receipt: v})
								return
							}
						}
						t.Fatal("unknown receipt")
					},
					OnClose: func(c *zws.Conn, err error) {
						if _, ok := bind.Session(c); ok || err != nil {
							t.Fatal("close lookup or cause", err)
						}
						closes++
						for i := range waits {
							w := &waits[i]
							if w.k != nil && !w.session.Valid() {
								w.history = w.history.Step(arrival{id: 17, stop: "closed"})
							}
						}
					},
				},
			}, wsurex.Options{Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { server = s },
				Core: zws.Options{AssemblyBytes: 16, OnComplete: collect,
					OnMessage: func(_ *zws.Conn, m zws.Message) {
						if len(m.Payload) != 2 || m.Opcode != zws.OpBinary || owed.id != 0 {
							t.Fatal("unexpected request")
						}
						owed = editReply{m.Payload[0], 7 + m.Payload[1]}
						applied++
					},
				},
			}, zh2.Options{})
			bind = p.a
			pump := func() {
				t.Helper()
				if err := p.pump(); err != nil {
					t.Fatal(err)
				}
			}
			sendReceipt := func() {
				t.Helper()
				if owed.id != 17 {
					t.Fatal("no receipt")
				}
				if _, err := server.Send(zws.OpBinary, []byte{owed.id, owed.revision}); err != nil {
					t.Fatal(err)
				}
				owed = editReply{}
				pump()
			}
			closeClient := func(s wsurex.Session) {
				t.Helper()
				if err := s.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				pump()
				if s.Valid() || server.Valid() {
					t.Fatal("live after close")
				}
			}
			p.open(t)
			prev, cur := &waits[0], &waits[1]
			core := prev.session.Core()
			prev.start(t, 3)
			pump()
			if mode == "cancel-first" {
				prev.history = prev.history.Step(arrival{id: 17, stop: "cancelled"})
			}
			var undelivered editReply
			if mode == "close-only" {
				undelivered = owed
				owed = editReply{}
			} else {
				sendReceipt()
			}
			closeClient(prev.session)
			if prev.k == nil || closes != 1 {
				t.Fatal("application wait was lost")
			}
			p.open(t)
			if cur.session == prev.session || core != cur.session.Core() {
				t.Fatal("expected generation reuse")
			}
			if _, err := prev.session.Send(zws.OpBinary, []byte("old")); err != zws.ErrStale {
				t.Fatal("revoked command", err)
			}
			cur.start(t, 5)
			pump()
			sendReceipt()
			gotNew := cur.take(t)
			gotOld := prev.take(t)
			want := decision{key: 17}
			expectedReturns := 4
			switch mode {
			case "receipt-first":
				want.answer = editReply{17, 10}
			case "cancel-first":
				want.stop = "cancelled"
				want.late = editReply{17, 10}
			case "close-only":
				want.stop = "closed"
				expectedReturns = 3
				if undelivered != (editReply{17, 10}) {
					t.Fatal("lost committed change")
				}
			}
			if gotOld != want || gotNew != (decision{key: 17, answer: editReply{17, 12}}) || returns != expectedReturns || applied != 2 {
				t.Fatal(gotOld, gotNew, returns, applied)
			}
			closeClient(cur.session)
			if closes != 2 {
				t.Fatal(closes)
			}
		})
	}
}

func TestSessionReopen(t *testing.T) {
	var session wsurex.Session
	var clientWake, parentWake, closed, published, failures int
	p := newPairWithParents(t, wsurex.Options{
		Sessions: 1, OnOpen: func(s wsurex.Session) { published++; session = s },
		OnOpenError: func(zh2.StreamRef, error) { failures++ },
		Core:        zws.Options{Commands: 1, Wake: func() { clientWake++ }, OnClose: func(*zws.Conn, error) { closed++ }},
	}, wsurex.Options{Sessions: 1, Accept: accept}, zh2.Options{Wake: func() { parentWake++ }}, zh2.Options{})
	p.open(t)
	old := session
	c := session.Core()
	tk, err := session.Ping(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if err := session.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || session.Valid() || closed != 1 || c.Retired() {
		t.Fatal("held old ticket", err)
	}
	clientWake, parentWake = 0, 0
	if err := tk.Return(); err != nil || !c.Retired() || clientWake == 0 {
		t.Fatal("no ticket wake", err)
	}
	clientWake, parentWake = 0, 0
	for range 3 {
		if h, err := p.a.Open(p.client, request); h != (zh2.StreamRef{}) || err != iox.ErrWouldBlock {
			t.Fatal("premature retry", h, err)
		}
	}
	if clientWake != 0 || parentWake != 0 {
		t.Fatal("refusal issued a wake")
	}
	state := p.a.Step(p.now, false)
	if state.Ready || clientWake != 1 || parentWake != 0 || closed != 1 || published != 1 || failures != 0 {
		t.Fatal("slot retirement notification", state, clientWake, parentWake)
	}
	p.open(t)
	if !session.Valid() || session == old || published != 2 || failures != 0 {
		t.Fatal("new session")
	}
	if err := session.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || session.Valid() || closed != 2 {
		t.Fatal(err)
	}
}

// Failed openings can restore several slots in the same visit. Only a
// pending client refusal requests another scheduling opportunity.
func TestOpeningWakeAfterWithdrawal(t *testing.T) {
	var wakes, failed int
	// The comma joining the two fields puts this offer one byte over the limit.
	oversized := slices.Clone(request)
	oversized[len(oversized)-1].Value = strings.Repeat("a", 1023)
	oversized = append(oversized, zh2.Header{Name: "sec-websocket-protocol", Value: "b"})
	p := newPair(t, wsurex.Options{
		Sessions:    2,
		Core:        zws.Options{Wake: func() { wakes++ }},
		OnOpenError: func(zh2.StreamRef, error) { failed++ },
	}, wsurex.Options{Accept: accept}, zh2.Options{})
	for round, blocked := range []bool{true, false, true} {
		var pending [2]zh2.StreamRef
		for i := range pending {
			r, err := p.a.Open(p.client, request)
			if err != nil {
				t.Fatal(err)
			}
			pending[i] = r
		}
		want := 0
		if blocked {
			if _, err := p.a.Open(p.client, request); err != iox.ErrWouldBlock {
				t.Fatal("expected a full table", err)
			}
			want = 1
		}
		// An invalid request must neither register a wake nor erase a valid one.
		if r, err := p.a.Open(p.client, oversized); r.Valid() || err != wsurex.ErrOpening {
			t.Errorf("round %d, oversized offer returned %v", round, err)
		}
		for _, r := range pending {
			if err := r.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
		}
		if failed != 2*(round+1) {
			t.Fatal("withdrawals", failed)
		}
		// Ignore the earlier terminal callbacks. Neither slot is free yet.
		wakes = 0
		for range 2 {
			if state := p.a.Step(p.now, false); state.Ready || !state.Deadline.IsZero() || wakes != want {
				t.Fatalf("round %d, state %+v, wakes %d, want %d", round, state, wakes, want)
			}
		}
	}
}

func TestSessionOutputPrefixes(t *testing.T) {
	for _, cut := range []int{5, 6, 7, 8} {
		for _, split := range []bool{false, true} {
			var client wsurex.Session
			var done zws.Ticket
			var completions int
			p := newPair(t, wsurex.Options{OnOpen: func(s wsurex.Session) { client = s },
				Core: zws.Options{OnComplete: func(tk zws.Ticket) { done = tk; completions++ }}},
				wsurex.Options{Accept: accept}, zh2.Options{})
			p.open(t)
			ticket, err := client.Send(zws.OpBinary, []byte{17, 3})
			if err != nil {
				t.Fatal(err)
			}
			p.a.Step(p.now, false)
			o, err := p.client.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := o.Ready(); !ok || err != nil {
				t.Fatal("ready", err)
			}
			b := o.Bytes()
			if len(b) != 17 || b[3] != zh2.FrameData || b[9] != 0x82 || b[10] != 0x82 {
				t.Fatalf("unexpected frame %x", b)
			}
			if err := o.Accept(); err != nil {
				t.Fatal(err)
			}
			left := 9 + cut
			if split {
				if err := o.Advance(13, iox.ErrWouldBlock); err != iox.ErrWouldBlock {
					t.Fatalf("partial: %v", err)
				}
				p.a.Step(p.now, false)
				if completions != 0 || len(o.Bytes()) != 4 {
					t.Fatal("premature completion or wrong suffix")
				}
				left -= 13
			}
			var cause error
			if cut < 8 {
				cause = errors.New("partial output")
			}
			if err := o.Advance(left, cause); err != cause {
				t.Fatalf("advance: %v", err)
			}
			if cause != nil {
				p.client.NotifyClosed()
			}
			p.a.Step(p.now, false)
			r, ok := ticket.Observe()
			if !ok || !r.Done || !r.Released || completions != 1 || done != ticket || r.WireWritten != cut || r.Written != max(0, cut-6) || (r.Err != nil) != (cause != nil) {
				t.Fatalf("cut=%d split=%t result=%+v, completions=%d", cut, split, r, completions)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
			if _, ok := ticket.Observe(); ok {
				t.Fatal("ticket remains valid")
			}
			if cause == nil {
				p.client.Abort(zh2.ErrClosed)
				p.client.NotifyClosed()
			}
			p.server.Abort(zh2.ErrClosed)
			p.server.NotifyClosed()
			if !p.a.Step(p.now, true).Retired || !p.b.Step(p.now, true).Retired {
				t.Fatal("unsettled")
			}
		}
	}
}
