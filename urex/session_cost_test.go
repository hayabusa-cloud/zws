// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/internal/testalloc"
	wsurex "code.hybscloud.com/zws/urex"
)

var cycles = [...]string{"single", "held", "denied", "pressure", "late", "silent", "recovery", "repeat"}

// The measured interval includes opening, all messages and dispositions,
// the close handshake and slot reuse. Only construction is excluded.
func (f *editPair) cycle(mode string) {
	f.open()
	first := edit{17, 3}
	switch mode {
	case "held":
		f.hold = true
	case "denied":
		if ok, err := f.try(first, 10, 20, false); ok || err != nil || f.attempts != 0 {
			panic("grant")
		}
	case "pressure":
		f.block = true
		if ok, err := f.try(first, 10, 20, true); ok || err != iox.ErrMore || f.attempts != 1 {
			panic("pressure")
		}
		f.block = false
	}
	f.start(first, 10, 20)
	if mode == "silent" || mode == "recovery" {
		f.service(20, false)
		var dst recoverySlot
		if mode == "recovery" {
			dst.result.value.id = 16
			if f.recover(&dst) {
				panic("full destination")
			}
			dst = recoverySlot{}
		}
		if !f.recover(&dst) || dst.result.value != (editReply{17, 10}) || f.discards != 1 || f.returns != 1 || f.history.Observe().Right.turn != sealed {
			panic("lost recovery")
		}
		f.close()
		return
	}
	if mode == "late" {
		f.service(5, true)
		if ok, _ := f.try(edit{18, 5}, 40, 50, true); ok {
			panic("early successor")
		}
	}
	f.now = 8
	f.publish(f.held)
	f.service(9, false)
	if f.hold {
		f.collect(f.ct)
		f.ct = zws.Ticket{}
		f.hold = false
	}
	x := f.history.Observe().Right
	if x.value != (editReply{17, 10}) || f.applied != 1 || f.returns != 2 || (mode == "late") != (x.verdict == cancelled) {
		panic("first result")
	}
	if mode != "single" {
		f.start(edit{18, 5}, 40, 50)
		f.publish(f.held)
		f.service(10, false)
		if f.previous != x || f.history.Observe().Right.value != (editReply{18, 15}) || f.answers+f.discards != 2 || f.applied != 2 || f.returns != 4 {
			panic("second result")
		}
	}
	f.close()
}

// A separate callback implementation supplies the same two-byte protocol
// and schedule, with no role, suspension, temporal product or shared reducer.
type directPair struct {
	requestBytes, replyBytes [2]byte
	p                        *pair
	client, server           wsurex.Session
	sent, replied            zws.Ticket
	staged                   edit
	owed, answer, previous   editReply
	revision, key            byte
	deny, hold, stopped      bool
	returns, closes          int
}

func newDirectPair(t testing.TB) *directPair {
	d := &directPair{}
	closeCB := func(_ *zws.Conn, err error) {
		if err != nil {
			panic(err)
		}
		d.closes++
	}
	d.p = newPair(t, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { d.client = s },
		Core: zws.Options{AssemblyBytes: 16, Commands: 1, OnClose: closeCB, Check: func(e zws.Event) error {
			if !e.Receive && d.deny {
				return iox.ErrMore
			}
			return nil
		}, OnComplete: func(tk zws.Ticket) {
			if tk != d.sent {
				panic("request collector")
			}
			if !d.hold {
				d.collect(&d.sent)
			}
		}, OnMessage: func(c *zws.Conn, m zws.Message) {
			s, ok := d.p.a.Session(c)
			if !ok || s != d.client || m.Opcode != zws.OpBinary || len(m.Payload) != 2 || m.Payload[0] != d.key || d.answer.id != 0 {
				panic("receipt")
			}
			d.answer = editReply{m.Payload[0], m.Payload[1]}
		}}}, wsurex.Options{Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { d.server = s },
		Core: zws.Options{AssemblyBytes: 16, Commands: 1, OnClose: closeCB, OnComplete: func(tk zws.Ticket) {
			if tk != d.replied {
				panic("receipt collector")
			}
			d.collect(&d.replied)
		}, OnMessage: func(c *zws.Conn, m zws.Message) {
			s, ok := d.p.b.Session(c)
			if !ok || s != d.server || m.Opcode != zws.OpBinary || len(m.Payload) != 2 || d.staged.id != 0 || d.owed.id != 0 {
				panic("edit")
			}
			d.staged = edit{m.Payload[0], m.Payload[1]}
		}}}, zh2.Options{})
	return d
}

func (d *directPair) collect(tk *zws.Ticket) {
	r, ok := tk.Observe()
	if !ok || !r.Done || !r.Released || r.Written != 2 || r.Err != nil || tk.Return() != nil {
		panic("return")
	}
	d.returns++
	*tk = zws.Ticket{}
}

func (d *directPair) pump() {
	if err := d.p.pump(); err != nil {
		panic(err)
	}
}

func (d *directPair) send(key, delta byte, grant bool) error {
	if !grant || d.sent != (zws.Ticket{}) || key <= d.key || d.key != 0 && d.answer.id != d.key || d.previous.id != 0 {
		return iox.ErrWouldBlock
	}
	d.requestBytes = [2]byte{key, delta}
	tk, err := d.client.Send(zws.OpBinary, d.requestBytes[:])
	if err != nil {
		return err
	}
	d.key, d.sent = key, tk
	d.previous, d.answer = d.answer, editReply{}
	d.pump()
	if d.staged != (edit{key, delta}) {
		panic("missing edit")
	}
	d.revision += d.staged.delta
	d.owed = editReply{d.staged.id, d.revision}
	d.staged = edit{}
	return nil
}

func (d *directPair) reply() {
	v := d.owed
	d.replyBytes = [2]byte{v.id, v.revision}
	tk, err := d.server.Send(zws.OpBinary, d.replyBytes[:])
	if err != nil {
		panic(err)
	}
	d.replied = tk
	d.owed = editReply{}
	d.pump()
	if d.answer != v {
		panic("missing receipt")
	}
}

func (d *directPair) cycle(mode string) {
	*d = directPair{p: d.p, revision: 7, hold: mode == "held"}
	if _, err := d.p.a.Open(d.p.client, request); err != nil {
		panic(err)
	}
	d.pump()
	a, b := d.client.Core(), d.server.Core()
	if mode == "denied" && d.send(17, 3, false) != iox.ErrWouldBlock {
		panic("grant")
	}
	if mode == "pressure" {
		d.deny = true
		if d.send(17, 3, true) != iox.ErrMore {
			panic("refusal")
		}
		d.deny = false
	}
	if err := d.send(17, 3, true); err != nil {
		panic(err)
	}
	if mode == "silent" || mode == "recovery" {
		d.stopped = true
		var recovery editReply
		if mode == "recovery" {
			recovery.id = 16
			if recovery.id != 0 && d.owed.id != 17 {
				panic("recovery full")
			}
			recovery = editReply{}
		}
		if recovery.id == 0 {
			recovery, d.owed = d.owed, editReply{}
		}
		if recovery != (editReply{17, 10}) || d.returns != 1 {
			panic("recovery")
		}
	} else {
		if mode == "late" {
			d.stopped = true
			if d.send(18, 5, true) != iox.ErrWouldBlock {
				panic("premature second send")
			}
		}
		d.reply()
		if d.hold {
			d.collect(&d.sent)
			d.hold = false
		}
		if d.answer != (editReply{17, 10}) || d.returns != 2 || d.stopped != (mode == "late") {
			panic("first result")
		}
		if mode != "single" {
			if err := d.send(18, 5, true); err != nil {
				panic(err)
			}
			d.reply()
			if d.previous != (editReply{17, 10}) || d.answer != (editReply{18, 15}) || d.returns != 4 {
				panic("second result")
			}
		}
	}
	if err := d.client.Close(zws.CloseNormal, nil, d.p.now.Add(time.Second)); err != nil {
		panic(err)
	}
	d.pump()
	if !a.Retired() || !b.Retired() || d.closes != 2 {
		panic("retirement")
	}
}

func cycleFor(t testing.TB, impl string) func(string) {
	if impl == "callback" {
		return newDirectPair(t).cycle
	}
	return newEditPair(impl == "typed").cycle
}

func TestSessionTurnCost(t *testing.T) {
	for _, impl := range []string{"fixed", "callback", "typed"} {
		for _, mode := range cycles {
			cycle := cycleFor(t, impl)
			run := func() { cycle(mode) }
			first, reused := testalloc.Count(run)
			t.Logf("%s/%s first=%d total across %d reuses=%d", impl, mode, first, testalloc.Reuses, reused)
			if impl != "typed" && (first != 0 || reused != 0) {
				t.Errorf("unexpected allocations for %s/%s", impl, mode)
			}
		}
	}
}

func BenchmarkSessionCycle(b *testing.B) {
	for _, impl := range []string{"fixed", "callback", "typed"} {
		for _, mode := range cycles {
			b.Run(impl+"/"+mode, func(b *testing.B) {
				cycle := cycleFor(b, impl)
				b.ReportAllocs()
				for b.Loop() {
					cycle(mode)
				}
			})
		}
	}
}
