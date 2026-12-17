// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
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

type edit struct{ id, delta byte }
type editReply struct{ id, revision byte }

func editRole(e edit) kont.Expr[editReply] {
	return sess.ExprSendThen(e, sess.ExprRecvBind(sess.ExprCloseDone[editReply]))
}

// The application reserves ID zero. Only a reply carrying the requested ID
// can satisfy the receive, independently of when the local write completes.
type editEvent struct {
	written bool
	reply   editReply
}

type writeObserved bool

func (w writeObserved) Step(e editEvent) writeObserved { return w || writeObserved(e.written) }
func (w writeObserved) Observe() bool                  { return bool(w) }

type matchingReply struct {
	id    byte
	reply editReply
}

func (r matchingReply) Step(e editEvent) matchingReply {
	if r.reply.id == 0 && e.reply.id == r.id {
		r.reply = e.reply
	}
	return r
}
func (r matchingReply) Observe() editReply { return r.reply }

type editClient struct {
	session wsurex.Session
	ticket  zws.Ticket
	payload [2]byte
	history tempo.Product[writeObserved, matchingReply, editEvent, bool, editReply]
}

// Only nil transfers the message. A policy can return ErrMore without
// admitting a command, even though takt would accept it as a dispatcher reply.
func (c *editClient) admit(k *kont.Suspension[editReply], granted bool) (*kont.Suspension[editReply], bool, error) {
	view, ok := cove.CheckSuspensionExpr(granted, k, cove.ExprAtom(func(g bool) bool { return g }))
	if !ok {
		return k, false, nil
	}
	e := view.Op().(sess.Send[edit]).Value
	c.payload = [2]byte{e.id, e.delta}
	ticket, err := c.session.Send(zws.OpBinary, c.payload[:])
	if err != nil {
		return k, true, err
	}
	c.ticket = ticket
	_, next := view.Resume(struct{}{})
	return next.Suspension, true, nil
}

func (c *editClient) Dispatch(op kont.Operation) (kont.Resumed, error) {
	switch op.(type) {
	case sess.Recv[editReply]:
		if reply := c.history.Observe().Right; reply.id != 0 {
			return reply, nil
		}
		if !c.session.Valid() {
			return nil, zws.ErrStale
		}
		return nil, iox.ErrWouldBlock
	case sess.Close:
		return struct{}{}, c.session.Close(zws.CloseNormal, nil, time.Time{})
	default:
		panic("unexpected edit protocol operation")
	}
}

func TestNativeGuardedSessionReceipt(t *testing.T) {
	change := edit{id: 17, delta: 3}
	const initialRevision byte = 7
	want, _ := sess.RunExpr(editRole(change), sess.ExprRecvBind(func(e edit) kont.Expr[struct{}] {
		return sess.ExprSendThen(editReply{e.id, initialRevision + e.delta}, sess.ExprCloseDone(struct{}{}))
	}))
	client := editClient{history: tempo.Both(writeObserved(false), matchingReply{id: change.id})}
	var server wsurex.Session
	var applied, received, closes int
	var committed editReply
	onClose := func(_ *zws.Conn, err error) {
		if err != nil {
			t.Error(err)
		}
		closes++
	}
	sr, _ := native(t, wsurex.Options{Accept: accept, OnOpen: func(s wsurex.Session) { server = s },
		Core: zws.Options{AssemblyBytes: 16, OnClose: onClose, OnMessage: func(_ *zws.Conn, m zws.Message) {
			if m.Opcode != zws.OpBinary || len(m.Payload) != 2 {
				t.Fatalf("unexpected edit %v", m)
			}
			applied++
			committed = editReply{m.Payload[0], initialRevision + m.Payload[1]}
		}},
	}, nil)
	cr, _ := native(t, wsurex.Options{OnOpen: func(s wsurex.Session) { client.session = s },
		Core: zws.Options{Commands: 1, AssemblyBytes: 16, OnClose: onClose, OnMessage: func(_ *zws.Conn, m zws.Message) {
			if m.Opcode != zws.OpBinary || len(m.Payload) != 2 {
				t.Fatalf("unexpected reply %v", m)
			}
			received++
			client.history = client.history.Step(editEvent{reply: editReply{m.Payload[0], m.Payload[1]}})
		}, OnComplete: func(ticket zws.Ticket) {
			if ticket == client.ticket {
				if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != nil || r.Written != 2 {
					t.Fatalf("edit write: %+v, live=%t", r, ok)
				}
				client.history = client.history.Step(editEvent{written: true})
			}
		}},
	}, func(b *wsurex.Binding, c *zh2.Conn) {
		if _, err := b.Open(c, request); err != nil {
			t.Fatal(err)
		}
	})
	if _, err := cr.Connect("tcp4", listen(t, sr)); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return client.session.Valid() && server.Valid() }, cr, sr)
	clientCore, serverCore := client.session.Core(), server.Core()
	held, err := client.session.Ping(nil)
	if err != nil {
		t.Fatal(err)
	}
	_, send := takt.Step(editRole(change))
	trySend := func(granted bool) (*kont.Suspension[editReply], bool, error) {
		return client.admit(send, granted)
	}
	if next, allowed, err := trySend(true); !allowed || next != send || err != iox.ErrWouldBlock {
		t.Fatalf("at capacity: same=%t allowed=%t err=%v", next == send, allowed, err)
	}
	pollNative(t, func() bool { r, _ := held.Observe(); return r.Done }, cr, sr)
	if err := held.Return(); err != nil {
		t.Fatal(err)
	}
	if next, allowed, err := trySend(false); allowed || next != send || err != nil || client.ticket != (zws.Ticket{}) {
		t.Fatal("returning capacity bypassed the current write grant")
	}
	recv, allowed, err := trySend(true)
	if !allowed || err != nil || recv == nil {
		t.Fatalf("admit edit: allowed=%t err=%v", allowed, err)
	}
	pollNative(t, func() bool { return client.history.Observe().Left && applied == 1 }, cr, sr)
	if err := client.ticket.Return(); err != nil {
		t.Fatal(err)
	}
	if _, next, err := takt.Advance(&client, recv); next != recv || err != iox.ErrWouldBlock {
		t.Fatal("the receive completed before the peer sent its receipt")
	}
	deliverReceipt := func(id byte) {
		t.Helper()
		before := received
		ticket, err := server.Send(zws.OpBinary, []byte{id, committed.revision})
		if err != nil {
			t.Fatal(err)
		}
		pollNative(t, func() bool {
			r, _ := ticket.Observe()
			return r.Done && received > before
		}, sr, cr)
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
	deliverReceipt(change.id + 1)
	if _, next, err := takt.Advance(&client, recv); next != recv || err != iox.ErrWouldBlock {
		t.Fatal("a receipt for another edit completed the receive")
	}
	deliverReceipt(committed.id)
	_, closeRole, err := takt.Advance(&client, recv)
	if err != nil || closeRole == nil {
		t.Fatalf("receive edit receipt: %v", err)
	}
	got, next, err := takt.Advance(&client, closeRole)
	if err != nil || next != nil || got != want || applied != 1 {
		t.Fatalf("role returned %+v, want %+v; applied=%d err=%v", got, want, applied, err)
	}
	pollNative(t, func() bool { return closes == 2 && clientCore.Retired() && serverCore.Retired() }, cr, sr)
}
