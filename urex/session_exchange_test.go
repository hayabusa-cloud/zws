// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"errors"
	"fmt"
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

// Negative control for a dispatcher that forwards a refusal as a reply.
type uncheckedSend struct{ session wsurex.Session }

func (d uncheckedSend) Dispatch(op kont.Operation) (kont.Resumed, error) {
	e := op.(sess.Send[edit]).Value
	_, err := d.session.Send(zws.OpBinary, []byte{e.id, e.delta})
	return struct{}{}, err
}

func TestEditAdmission(t *testing.T) {
	var c editClient
	var deny error
	received := 0
	p := newPair(t, wsurex.Options{
		OnOpen: func(s wsurex.Session) { c.session = s },
		Core: zws.Options{Commands: 1, Check: func(e zws.Event) error {
			if e.Receive {
				return nil
			}
			return deny
		}},
	}, wsurex.Options{Accept: accept, Core: zws.Options{AssemblyBytes: 16, OnMessage: func(_ *zws.Conn, m zws.Message) {
		if string(m.Payload) != "\x11\x03" {
			t.Fatal("wrong edit")
		}
		received++
	}}}, zh2.Options{})
	p.open(t)
	change := edit{17, 3}
	_, k := takt.Step(editRole(change))
	deny = iox.ErrMore
	_, next, err := takt.Advance(uncheckedSend{c.session}, k)
	if err != deny || c.ticket != (zws.Ticket{}) || next == nil {
		t.Fatal("unexpected raw dispatch result")
	}
	if _, ok := next.Op().(sess.Recv[editReply]); !ok {
		t.Fatalf("next action %T", next.Op())
	}
	next.Discard()
	if err := p.pump(); err != nil || received != 0 {
		t.Fatal(err, received)
	}

	_, k = takt.Step(editRole(change))
	deny = nil
	ping, err := c.session.Ping(nil)
	if err != nil {
		t.Fatal(err)
	}
	if next, _, err := c.admit(k, true); next != k || err != iox.ErrWouldBlock {
		t.Fatal("no command capacity", err)
	}
	if err := p.pump(); err != nil || ping.Return() != nil {
		t.Fatal("return ping", err)
	}
	if next, allowed, err := c.admit(k, false); next != k || allowed || err != nil {
		t.Fatal("grant renewed by ticket return")
	}
	attempt := func(grant bool) (*kont.Suspension[editReply], error) {
		next, _, err := c.admit(k, grant)
		return next, err
	}
	for _, reason := range []error{iox.ErrWouldBlock, iox.ErrMore, fmt.Errorf("wrapped: %w", iox.ErrMore), errors.Join(iox.ErrWouldBlock, iox.ErrMore), errors.New("denied")} {
		deny = reason
		if next, err := attempt(true); next != k || err != reason || c.ticket != (zws.Ticket{}) {
			t.Fatal("refusal changed send", err)
		}
	}
	deny = nil
	if next, err := attempt(false); next != k || err != nil || c.ticket != (zws.Ticket{}) {
		t.Fatal("bypassed grant")
	}
	next, err = attempt(true)
	if err != nil || next == nil || c.ticket == (zws.Ticket{}) {
		t.Fatal("no admission", err)
	}
	if _, ok := next.Op().(sess.Recv[editReply]); !ok {
		t.Fatal("missing receive")
	}
	if err := p.pump(); err != nil || received != 1 {
		t.Fatal(err, received)
	}
	if res, ok := c.ticket.Observe(); !ok || !res.Done || res.Err != nil || res.Written != 2 {
		t.Fatal(res)
	}
	if err := c.ticket.Return(); err != nil {
		t.Fatal(err)
	}
	if _, still, err := takt.Advance(&c, next); err != iox.ErrWouldBlock || still != next {
		t.Fatal("write completed receive")
	}
	next.Discard()
	if err := c.session.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || c.session.Valid() {
		t.Fatal(err)
	}
}

// Hold only the selected driver turn. Both peers use the ordinary protocol
// parsers, parent commands and stream callbacks of the real binding.
func TestSessionReceiptOverlap(t *testing.T) {
	for _, mode := range []string{"early-return", "held-completion", "late-driver", "late-driver-gated"} {
		t.Run(mode, func(t *testing.T) {
			late := mode == "late-driver" || mode == "late-driver-gated"
			gated := mode == "late-driver-gated"
			var client editClient
			var server wsurex.Session
			var held zws.Ticket
			var staged edit
			var pending editReply
			var receipts []editReply
			revision := byte(7)
			applied, attempts, returned, collected := 0, 0, 0, 0
			collect := func(tk zws.Ticket) {
				t.Helper()
				r, ok := tk.Observe()
				if !ok || !r.Done || r.Err != nil || r.Written != 2 || tk.Return() != nil {
					t.Fatalf("bad return %+v", r)
				}
				if _, ok := tk.Observe(); ok {
					t.Fatal("still live after return")
				}
			}
			returnReply := func(tk zws.Ticket) {
				t.Helper()
				if tk != held {
					t.Fatal("misrouted ticket")
				}
				collect(tk)
				held = zws.Ticket{}
				returned++
			}
			p := newPair(t, wsurex.Options{
				Sessions: 1, OnOpen: func(s wsurex.Session) { client.session = s },
				Core: zws.Options{Commands: 1, AssemblyBytes: 16,
					OnComplete: func(tk zws.Ticket) {
						if tk != client.ticket {
							t.Fatal("wrong request ticket")
						}
						collect(tk)
						client.ticket = zws.Ticket{}
						collected++
						client.history = client.history.Step(editEvent{written: true})
					},
					OnMessage: func(_ *zws.Conn, m zws.Message) {
						if m.Opcode != zws.OpBinary || len(m.Payload) != 2 {
							t.Fatal("invalid reply")
						}
						r := editReply{m.Payload[0], m.Payload[1]}
						receipts = append(receipts, r)
						client.history = client.history.Step(editEvent{reply: r})
					}},
			}, wsurex.Options{
				Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { server = s },
				Core: zws.Options{Commands: 1, AssemblyBytes: 16,
					OnComplete: func(tk zws.Ticket) {
						if mode != "held-completion" || applied > 1 {
							returnReply(tk)
						}
					},
					OnMessage: func(_ *zws.Conn, m zws.Message) {
						if m.Opcode != zws.OpBinary || len(m.Payload) != 2 || staged.id != 0 || pending.id != 0 {
							t.Fatal("no free cell or invalid edit")
						}
						staged = edit{m.Payload[0], m.Payload[1]}
					}},
			}, zh2.Options{})
			p.open(t)
			pump := func() {
				t.Helper()
				if err := p.pump(); err != nil {
					t.Fatal(err)
				}
			}
			commit := func(e edit) {
				t.Helper()
				if staged != e || pending.id != 0 {
					t.Fatal(staged, pending)
				}
				revision += e.delta
				applied++
				pending = editReply{e.id, revision}
				staged = edit{}
			}
			grant := true
			allowed := cove.ExprAtom(func(v bool) bool { return v })
			denied := errors.New("disclosure withheld")
			flush := func() error {
				if !cove.NeedExpr(grant, allowed) {
					return denied
				}
				t.Helper()
				if pending.id == 0 {
					t.Fatal("attempt without an owed reply")
				}
				attempts++
				tk, err := server.Send(zws.OpBinary, []byte{pending.id, pending.revision})
				if err != nil {
					if tk != (zws.Ticket{}) {
						t.Fatal("refusal created a ticket")
					}
					return err
				}
				if held != (zws.Ticket{}) {
					t.Fatal("collector overwritten")
				}
				held = tk
				pending = editReply{}
				return nil
			}
			// Transfer a single direction without servicing the other binding.
			move := func(a, b *zh2.Conn, arrived func() bool) {
				t.Helper()
				for range 16 {
					if ok, err := transport(a, b); err != nil || !ok {
						t.Fatal("missing output", err)
					}
					if arrived() {
						return
					}
				}
				t.Fatal("no delivery")
			}
			var beforeFirst, beforeSecond bool
			expected := []editReply{{17, 10}, {18, 15}}
			for i, e := range []edit{{17, 3}, {18, 5}} {
				if client.ticket != (zws.Ticket{}) || len(receipts) != i {
					t.Fatal("client advanced early")
				}
				client.history = tempo.Both(writeObserved(false), matchingReply{id: e.id})
				_, k := takt.Step(editRole(e))
				next, granted, err := client.admit(k, true)
				if !granted || err != nil {
					t.Fatal("send", err)
				}
				tk := client.ticket
				if late {
					p.a.Step(p.now, false)
					move(p.client, p.server, func() bool { return staged.id != 0 })
				} else {
					pump()
				}
				commit(e)
				if i == 1 && mode != "early-return" {
					previous := held
					r, ok := previous.Observe()
					if !ok || r.Done == late || returned != 0 {
						t.Fatal("wrong schedule", r, returned)
					}
					beforeSecond = !r.Done
					if !gated {
						if err := flush(); err != iox.ErrWouldBlock {
							t.Fatal("expected full command slot", err)
						}
					}
					if pending != expected[1] || held != previous || len(receipts) != 1 {
						t.Fatal("lost obligation")
					}
					grant = false
					tries := attempts
					if flush() != denied || held != previous || pending != expected[1] || attempts != tries {
						t.Fatal("disclosure before collection")
					}
					if late {
						p.b.Step(p.now, false)
					} else {
						returnReply(previous)
					}
					if flush() != denied || attempts != tries || applied != 2 || len(receipts) != 1 {
						t.Fatal("collection bypassed disclosure policy")
					}
					grant = true
					if returned != 1 || held != (zws.Ticket{}) || pending != expected[1] {
						t.Fatal("collector changed work cell")
					}
				}
				if err := flush(); err != nil {
					t.Fatal(err)
				}
				if late && i == 0 {
					p.b.Step(p.now, false)
					move(p.server, p.client, func() bool { return len(receipts) == 1 })
					r, ok := tk.Observe()
					beforeFirst = ok && !r.Done && !client.history.Observe().Left
					if !beforeFirst {
						t.Fatal("client command already finished")
					}
				} else {
					pump()
				}
				_, end, err := takt.Advance(&client, next)
				if err != nil || end == nil {
					t.Fatal("receive", err)
				}
				if _, ok := end.Op().(sess.Close); !ok {
					t.Fatal("missing local role end")
				}
				got, tail := end.Resume(struct{}{})
				if tail != nil || got != expected[i] || len(receipts) != i+1 || receipts[i] != got {
					t.Fatal("wrong result", got, receipts)
				}
				if late && i == 0 {
					p.a.Step(p.now, false)
				}
				if !client.history.Observe().Left || client.history.Observe().Right != got {
					t.Fatal("lost local or remote result")
				}
			}
			wantAttempts := 2
			if mode == "held-completion" || mode == "late-driver" {
				wantAttempts++
			}
			if beforeFirst != late || beforeSecond != late || collected != 2 || returned != 2 || attempts != wantAttempts || applied != 2 || revision != 15 || pending.id != 0 || staged.id != 0 || held != (zws.Ticket{}) {
				t.Fatal(collected, returned, attempts, applied, revision)
			}
			a, b := client.session.Core(), server.Core()
			if err := client.session.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			pump()
			if !a.Retired() || !b.Retired() {
				t.Fatal("retirement")
			}
		})
	}
}
