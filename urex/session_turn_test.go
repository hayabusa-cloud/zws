// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

type editPair struct {
	editTurn
	p            *pair
	block, hold  bool
	server       wsurex.Session
	ccore, score *zws.Conn
	outgoing     receiptCollector
	revisionWrite
	applied, returns, closes int
}

func (f *editPair) pump() {
	if e := f.p.pump(); e != nil {
		panic(e)
	}
}

func (f *editPair) collect(t zws.Ticket) {
	r, ok := t.Observe()
	if !ok || !r.Done || !r.Released || r.Written != 2 || r.Err != nil || t.Return() != nil {
		panic("wrong ticket disposition")
	}
	f.returns++
}

func newEditPair(typed bool) *editPair {
	f := &editPair{}
	f.typed = typed
	closeCB := func(_ *zws.Conn, e error) {
		if e != nil {
			panic(e)
		}
		f.closes++
	}
	var err error
	f.p, err = connectPair(wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { f.client = s; f.ccore = s.Core() },
		Core: zws.Options{Commands: 1, AssemblyBytes: 16, OnClose: closeCB,
			Check: func(e zws.Event) error {
				if !e.Receive && f.block {
					return iox.ErrMore
				}
				return nil
			},
			OnMessage: func(c *zws.Conn, m zws.Message) {
				if g, ok := f.p.a.Session(c); !ok || g != f.client || m.Opcode != zws.OpBinary || len(m.Payload) != 2 {
					panic("client routing")
				}
				f.history = f.history.Step(observation{at: f.now, reply: editReply{m.Payload[0], m.Payload[1]}})
			},
			OnComplete: func(tk zws.Ticket) {
				if tk != f.ct {
					panic("client collector")
				}
				f.history = f.history.Step(observation{at: f.now, written: true})
				if !f.hold {
					f.collect(tk)
					f.ct = zws.Ticket{}
				}
			}}}, wsurex.Options{Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { f.server = s; f.score = s.Core() },
		Core: zws.Options{Commands: 1, AssemblyBytes: 16, OnClose: closeCB,
			OnMessage: func(c *zws.Conn, m zws.Message) {
				if g, ok := f.p.b.Session(c); !ok || g != f.server || m.Opcode != zws.OpBinary || len(m.Payload) != 2 || f.held.id != 0 {
					panic("server staging")
				}
				if !f.stage(m) {
					panic("invalid edit")
				}
			},
			OnComplete: func(tk zws.Ticket) {
				result, ok := tk.Observe()
				if !ok || tk != f.outgoing.ticket || result.Err != nil || result.Written != 2 || !f.outgoing.settle() {
					panic("server collector")
				}
				f.returns++
			},
		}}, zh2.Options{}, zh2.Options{})
	if err != nil {
		panic(err)
	}
	return f
}

func (f *editPair) open() {
	*f = editPair{editTurn: editTurn{typed: f.typed}, p: f.p, revisionWrite: revisionWrite{revision: 7}}
	if _, e := f.p.a.Open(f.p.client, request); e != nil {
		panic(e)
	}
	f.pump()
	if !f.client.Valid() || !f.server.Valid() {
		panic("opening")
	}
}

func (f *editPair) close() {
	if f.receiving || f.k != nil || f.held.id != 0 || f.staged.id != 0 || f.ct != (zws.Ticket{}) || f.outgoing.value.id != 0 || f.cbuf[0] != 0 {
		panic("live obligation")
	}
	if err := f.client.Close(zws.CloseNormal, nil, f.p.now.Add(time.Second)); err != nil {
		panic(err)
	}
	f.pump()
	if f.closes != 2 || !f.ccore.Retired() || !f.score.Retired() {
		panic("retirement")
	}
}

func (f *editPair) publish(v editReply) {
	// An unrelated message must not replace the outstanding receipt.
	work := &f.revisionWrite
	if v != f.held {
		work = &revisionWrite{held: v}
	}
	if ok, err := work.disclose(f.server, true, &f.outgoing); !ok || err != nil {
		panic("server send")
	}
	f.pump()
}

func (f *editPair) start(e edit, d, u int) {
	if ok, err := f.try(e, d, u, true); !ok || err != nil {
		panic("missed admission")
	}
	f.pump()
	if !f.commit(true, true) {
		panic("missing commit")
	}
	f.applied++
}

type recoverySlot struct {
	result   receiptCollector
	decision verdict
}

// The application owns the immutable receipt until the transfer succeeds.
func (f *editPair) recover(dst *recoverySlot) bool {
	if dst.result.value.id != 0 || f.held.id == 0 {
		return false
	}
	*dst = recoverySlot{receiptCollector{origin: f.server, value: f.held}, f.history.Observe().Right.verdict}
	f.held = editReply{}
	return true
}

type cut struct {
	Written                                        bool
	X                                              exchange
	Held, Reading                                  bool
	Attempts, Applied, Returned, Answers, Discards int
	Owed                                           editReply
}

func (f *editPair) cut() cut {
	h := f.history.Observe()
	return cut{h.Left, h.Right, f.ct != (zws.Ticket{}), f.receiving, f.attempts, f.applied, f.returns, f.answers, f.discards, f.held}
}

func TestReceiptStorage(t *testing.T) {
	for _, typed := range []bool{true, false} {
		f := newEditPair(typed)
		f.open()
		if ok, err := f.try(edit{17, 3}, 10, 20, true); !ok || err != nil {
			t.Fatal(err)
		}
		f.pump()
		if f.commit(false, true) || f.commit(true, false) || f.revision != 7 || f.staged != (edit{17, 3}) || !f.commit(true, true) || f.commit(true, true) {
			t.Fatal("mutation requires authority and a reserved receipt", f.revisionWrite)
		}
		if ok, err := f.disclose(f.server, false, &f.outgoing); ok || err != nil {
			t.Fatal("disclosure", err)
		}
		f.service(20, false)
		dst := recoverySlot{result: receiptCollector{value: editReply{15, 7}}}
		if f.recover(&dst) || dst.result.value.id != 15 || f.held != (editReply{17, 10}) || f.history.Observe().Right.turn != sealed {
			t.Fatal("lost recovery owner")
		}
		dst = recoverySlot{}
		if !f.recover(&dst) || f.recover(&dst) || dst.result.origin != f.server || dst.result.value != (editReply{17, 10}) || dst.decision != expired {
			t.Fatal("wrong recovery", dst)
		}
		f.close()

		f.open()
		for _, e := range []edit{{17, 3}, {18, 5}} {
			f.start(e, 10, 20)
			f.publish(f.held)
			f.service(2, false)
		}
		third := edit{19, 2}
		if ok, err := f.try(third, 10, 20, true); ok || err != nil || f.attempts != 2 || f.previous.value != (editReply{17, 10}) {
			t.Fatal("overwrote unread result")
		}
		f.previous = exchange{}
		if ok, err := f.try(third, 10, 20, false); ok || err != nil || f.attempts != 2 {
			t.Fatal("missing grant")
		}
		f.start(third, 10, 20)
		f.publish(f.held)
		f.service(3, false)
		if f.previous.value != (editReply{18, 15}) || f.history.Observe().Right.value != (editReply{19, 17}) {
			t.Fatal("lost receipt")
		}
		f.close()
	}
}

func TestReceiptCommandFailure(t *testing.T) {
	var s wsurex.Session
	p := newPair(t, wsurex.Options{}, wsurex.Options{Accept: accept, Core: zws.Options{Commands: 1}, OnOpen: func(v wsurex.Session) { s = v }}, zh2.Options{})
	p.open(t)
	w := revisionWrite{revision: 7, staged: edit{17, 3}}
	var c receiptCollector
	ping, err := s.Ping(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !w.commit(true, true) {
		t.Fatal("no edit")
	}
	if ok, err := w.disclose(s, true, &c); ok || err != iox.ErrWouldBlock || w.held != (editReply{17, 10}) {
		t.Fatal("lost blocked receipt", err)
	}
	if err := p.pump(); err != nil || ping.Return() != nil {
		t.Fatal("ping", err)
	}
	if ok, err := w.disclose(s, true, &c); !ok || err != nil {
		t.Fatal(err)
	}
	original := c.ticket
	s.Core().Abort(zws.ErrAbnormal)
	if !c.settle() || c.settle() || c.result.Err == nil || !c.result.Done || c.result.Written != 0 || c.result.WireWritten != 0 || c.origin != s || c.value != (editReply{17, 10}) || w.commit(true, true) || w.revision != 10 {
		t.Fatal("lost failed receipt", c)
	}
	if _, ok := original.Observe(); ok {
		t.Fatal("live ticket")
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
}

type schedule struct {
	label               string
	at, cutoff          int
	stop, timeout, hold bool
	want                verdict
	permit              bool
}

func runSchedule(t *testing.T, typed bool, s schedule) (trace [6]cut) {
	f := newEditPair(typed)
	f.open()
	e := edit{17, 3}
	next := edit{18, 5}
	f.hold = s.hold
	f.block = true
	if ok, err := f.try(e, 10, s.cutoff, true); ok || err != iox.ErrMore || f.receiving || f.history.Observe().Right.turn != available {
		t.Fatal("refused but advanced")
	}
	k := f.k
	if ok, err := f.try(e, 10, s.cutoff, false); ok || err != nil || k != f.k || f.attempts != 1 {
		t.Fatal("retry grant")
	}
	f.block = false
	f.start(e, 10, s.cutoff)
	trace[0] = f.cut()
	if !trace[0].Written || trace[0].X.turn != awaiting || trace[0].Owed != (editReply{17, 10}) {
		t.Fatal(trace)
	}
	if s.stop {
		f.service(5, true)
	}
	if s.timeout {
		f.service(10, false)
	}
	trace[1] = f.cut()
	blocked := func() {
		t.Helper()
		at := f.attempts
		if ok, err := f.try(next, 40, 50, true); ok || err != nil || at != f.attempts {
			t.Fatal("started before evidence", f.cut())
		}
	}
	blocked()
	f.now = max(f.now, 6)
	f.publish(editReply{99, 50})
	blocked()
	if f.history.Observe().Right.value.id != 0 {
		t.Fatal("unrelated receipt")
	}
	trace[2] = f.cut()
	if s.at == 0 {
		f.service(s.cutoff, false)
	} else {
		f.now = s.at
		f.publish(f.held)
	}
	trace[3] = f.cut()
	// Delay delivery until after both bounds. A timely value must survive.
	f.service(25, false)
	trace[4] = f.cut()
	x := trace[4].X
	if x.verdict != s.want || (x.turn == available) != s.permit || f.discards+f.answers != 1 || f.k != nil {
		t.Fatal("decision", trace)
	}
	if (s.want == answered) != (f.answers == 1) || s.at != 0 && x.value != (editReply{17, 10}) {
		t.Fatal("value", trace)
	}
	if s.hold {
		blocked()
		f.collect(f.ct)
		f.ct = zws.Ticket{}
		f.hold = false
	}
	if s.permit {
		if ok, err := f.try(next, 40, 50, false); ok || err != nil {
			t.Fatal("grant bypassed")
		}
		if ok, err := f.try(e, 40, 50, true); ok || err != nil {
			t.Fatal("reused key")
		}
		f.start(next, 40, 50)
		f.publish(f.held)
		f.service(26, false)
		if f.previous != x || f.history.Observe().Right.value != (editReply{18, 15}) || f.applied != 2 || f.returns != 5 {
			t.Fatal("repeat", f.cut())
		}
	} else {
		blocked()
		if x.turn != sealed || f.applied != 1 {
			t.Fatal("reopened", f.cut())
		}
		// Settle a permanently undisclosed result in an accepting recovery cell.
		if s.at == 0 {
			var dst recoverySlot
			if !f.recover(&dst) || dst.result.value != (editReply{17, 10}) || dst.decision != s.want {
				t.Fatal("missing recovery")
			}
		}
	}
	trace[5] = f.cut()
	f.close()
	return
}

func TestSessionTurn(t *testing.T) {
	for i, e := range []edit{{17, 3}, {18, 5}} {
		base := []byte{7, 10}[i]
		want, _ := sess.RunExpr(editRole(e), sess.ExprRecvBind(func(in edit) kont.Expr[struct{}] {
			return sess.ExprSendThen(editReply{in.id, base + in.delta}, sess.ExprCloseDone(struct{}{}))
		}))
		if want != (editReply{e.id, []byte{10, 15}[i]}) {
			t.Fatal("dual role", want)
		}
	}
	for _, s := range []schedule{
		{"before", 9, 20, false, false, false, answered, true},
		{"at-deadline", 10, 20, false, false, false, expired, true},
		{"after", 11, 20, false, false, false, expired, true},
		{"cancel", 8, 20, true, false, false, cancelled, true},
		{"timeout-first", 12, 20, false, true, false, expired, true},
		{"late-ticket", 8, 20, true, false, true, cancelled, true},
		{"cutoff", 20, 20, false, false, false, expired, false},
		{"cutoff-after-cancel", 21, 20, true, false, false, cancelled, false},
		{"no-grace", 10, 10, false, false, false, expired, false},
		{"no-receipt", 0, 20, false, true, false, expired, false},
	} {
		t.Run(s.label, func(t *testing.T) {
			a, b := runSchedule(t, true, s), runSchedule(t, false, s)
			if a != b {
				t.Fatalf("typed %+v fixed %+v", a, b)
			}
			t.Logf("exchange %s %v", s.label, a)
		})
	}
}

func TestSessionPendingIntent(t *testing.T) {
	for _, typed := range []bool{true, false} {
		f := newEditPair(typed)
		f.open()
		e := edit{17, 3}
		if ok, err := f.try(e, 10, 20, false); ok || err != nil {
			t.Fatal("no grant")
		}
		k := f.k
		if ok, err := f.try(edit{17, 5}, 30, 40, true); ok || err != nil || k != f.k {
			t.Fatal("replaced pending operand")
		}
		f.now = 10
		if ok, err := f.try(e, 30, 40, true); ok || err != zws.ErrDeadline || f.attempts != 0 || f.k != nil || f.cbuf[0] != 0 {
			t.Fatal("extended deadline", err)
		}
		if typed {
			if _, _, ok := k.TryResume(struct{}{}); ok {
				t.Fatal("expired send remained usable")
			}
		}
		f.close()
	}
}

func TestSessionCloseDuringEdit(t *testing.T) {
	for _, typed := range []bool{true, false} {
		f := newEditPair(typed)
		change := edit{17, 3}
		f.open()
		if ok, err := f.try(change, 10, 20, false); ok || err != nil {
			t.Fatal("expected to wait for permission", err)
		}
		k := f.k
		f.service(0, false)
		if f.cbuf[0] != change.id || f.k != k || typed && k == nil {
			t.Fatal("lost pending send while open")
		}
		if err := f.client.Close(zws.CloseNormal, nil, time.Time{}); err != nil {
			t.Fatal(err)
		}
		// The session is still live, but no grant can enable this send.
		f.service(1, false)
		if !f.client.Valid() {
			t.Fatal("session went stale before the closing handshake")
		}
		if f.cbuf[0] != 0 || f.k != nil || f.attempts != 0 {
			t.Fatalf("send after close: operand %v, pending %t, attempts %d", f.cbuf, f.k != nil, f.attempts)
		}
		if typed {
			if _, _, ok := k.TryResume(struct{}{}); ok {
				t.Fatal("withdrawn send remained usable")
			}
		}
		f.pump()
		if f.closes != 2 {
			t.Fatal("incomplete close")
		}

		// After admission the reply can cross the client's Close on the wire.
		f.open()
		f.start(change, 10, 20)
		if err := f.client.Close(zws.CloseNormal, nil, time.Time{}); err != nil {
			t.Fatal(err)
		}
		f.service(1, false)
		f.publish(f.held)
		f.service(2, false)
		if f.answers != 1 || f.history.Observe().Right.value != (editReply{17, 10}) || f.returns != 2 || f.closes != 2 {
			t.Fatal("lost reply during close", f.cut())
		}
	}
}

func TestWithdrawBeforeAdmission(t *testing.T) {
	for _, typed := range []bool{false, true} {
		f := newEditPair(typed)
		f.open()
		f.block = true
		if ok, err := f.try(edit{17, 3}, 10, 20, true); ok || err != iox.ErrMore {
			t.Fatal("admission")
		}
		f.service(1, true)
		if f.cbuf[0] != 0 || f.k != nil {
			t.Fatal("send survived withdrawal")
		}
		if f.history.Observe().Right.turn != available || f.receiving || f.applied != 0 || f.ct != (zws.Ticket{}) {
			t.Fatal(f.cut())
		}
		f.block = false
		f.start(edit{18, 5}, 10, 20)
		f.publish(f.held)
		f.service(8, false)
		if f.history.Observe().Right.value != (editReply{18, 12}) || f.applied != 1 || f.returns != 2 {
			t.Fatal("unadmitted request affected next edit")
		}
		f.close()
	}
}
