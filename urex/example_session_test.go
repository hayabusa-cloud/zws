// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"fmt"

	"code.hybscloud.com/cove"
	"code.hybscloud.com/cove/step"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/takt"
	"code.hybscloud.com/tempo"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

// The owner records arrival time even if it services the wait later.
// A late receipt may release a turn after the caller has given up.
type verdict uint8

const (
	undecided verdict = iota
	answered
	cancelled
	expired
)

type permission uint8

const (
	available permission = iota
	awaiting
	sealed
)

type observation struct {
	at              int
	reply           editReply
	cancel, written bool
}

type sent bool

func (s sent) Observe() bool           { return bool(s) }
func (s sent) Step(e observation) sent { return s || sent(e.written) }

type exchange struct {
	key              byte
	deadline, cutoff int
	verdict          verdict
	turn             permission
	value            editReply
}

func (x exchange) Observe() exchange { return x }
func (x exchange) Step(e observation) exchange {
	if x.key == 0 {
		return x
	}
	if x.verdict == undecided {
		switch {
		case e.at >= x.deadline:
			x.verdict = expired
		case e.cancel:
			x.verdict = cancelled
		}
	}
	if x.turn == awaiting && e.at >= x.cutoff {
		x.turn = sealed
	}
	if e.reply.id == x.key && x.value.id == 0 {
		x.value = e.reply
		if x.verdict == undecided {
			x.verdict = answered
		}
		if x.turn == awaiting {
			x.turn = available
		}
	}
	return x
}

type admission struct {
	turn                 permission
	free, granted, fresh bool
}

// A free turn can hold the edit while the caller waits for permission.
func (a admission) canReserve() bool {
	return a.turn == available && a.free && a.fresh
}

var canStart = cove.All(
	admission.canReserve,
	func(a admission) bool { return a.granted },
)

// This example keeps one previous result until the application takes it.
// The fixed form represents the send by its operand and the receive by a bit.
type editTurn struct {
	typed                            bool
	client                           wsurex.Session
	ct                               zws.Ticket
	cbuf                             [2]byte
	intentDeadline, intentCutoff     int
	previous                         exchange
	now, attempts, answers, discards int
	receiving                        bool
	k                                *kont.Suspension[editReply]
	history                          tempo.Product[sent, exchange, observation, bool, exchange]
}

func (f *editTurn) withdraw() {
	if f.cbuf[0] == 0 {
		return
	}
	if f.k != nil {
		f.k.Discard()
		f.k = nil
	}
	f.cbuf = [2]byte{}
}

// The same operand and absolute bounds survive every retry. A successful
// call must install both the collector and the expected key before resuming.
func (f *editTurn) try(e edit, deadline, cutoff int, granted bool) (bool, error) {
	f.history = f.history.Step(observation{at: f.now})
	x := f.history.Observe().Right
	a := admission{
		turn:    x.turn,
		free:    !f.receiving && f.ct == (zws.Ticket{}) && f.previous.key == 0,
		granted: granted,
		fresh:   e.id > x.key,
	}
	if f.cbuf[0] == 0 {
		if !a.canReserve() {
			return false, nil
		}
		f.cbuf = [2]byte{e.id, e.delta}
		f.intentDeadline, f.intentCutoff = deadline, cutoff
		if f.typed {
			_, f.k = takt.Step(editRole(e))
		}
	} else if f.cbuf != ([2]byte{e.id, e.delta}) {
		return false, nil
	}
	if f.now >= f.intentDeadline {
		f.withdraw()
		return false, zws.ErrDeadline
	}
	core := f.client.Core()
	if core == nil {
		f.withdraw()
		return false, zws.ErrStale
	}
	if core.Phase() != zws.WsPhaseOpen {
		f.withdraw()
		return false, zws.ErrClosed
	}
	var view step.View[admission, editReply]
	if f.typed {
		view = step.Observe(a, f.k)
		if !view.PendingIf(canStart) {
			return false, nil
		}
		if view.Op().(sess.Send[edit]).Value != e {
			panic("changed send")
		}
	} else if !canStart(a) {
		return false, nil
	}
	f.attempts++
	tk, err := f.client.Send(zws.OpBinary, f.cbuf[:])
	if err != nil {
		if tk != (zws.Ticket{}) {
			panic("refusal with a ticket")
		}
		if err != iox.ErrMore && err != iox.ErrWouldBlock && iox.IsFailure(err) {
			f.withdraw()
		}
		return false, err
	}
	f.previous = x
	f.ct = tk
	f.history = tempo.Both(sent(false), exchange{key: e.id, deadline: f.intentDeadline, cutoff: f.intentCutoff, turn: awaiting})
	f.receiving = true
	f.cbuf = [2]byte{}
	if f.typed {
		_, recv := view.Resume(struct{}{})
		f.k = recv.Suspension
		if _, ok := f.k.Op().(sess.Recv[editReply]); !ok {
			panic("missing receive")
		}
	}
	return true, nil
}

func (f *editTurn) service(at int, stop bool) {
	f.now = at
	core := f.client.Core()
	stop = stop || core == nil
	// Closing rules out a new send. A reply can still arrive until input ends.
	if f.cbuf[0] != 0 && (stop || core.Phase() != zws.WsPhaseOpen || at >= f.intentDeadline) {
		f.withdraw()
	}
	f.history = f.history.Step(observation{at: at, cancel: stop})
	x := f.history.Observe().Right
	if !f.receiving || x.verdict == undecided {
		return
	}
	f.receiving = false
	if x.verdict == answered {
		f.answers++
		if f.typed {
			_, end := f.k.Resume(x.value)
			if _, ok := end.Op().(sess.Close); !ok {
				panic("local end")
			}
			got, next := end.Resume(struct{}{})
			if next != nil || got != x.value {
				panic("result")
			}
		}
	} else {
		f.discards++
		if f.typed {
			f.k.Discard()
		}
	}
	f.k = nil
}

// Keep the current edit separate from the collector for the previous
// receipt. Neither field aliases a callback's borrowed message.
type revisionWrite struct {
	revision byte
	staged   edit
	held     editReply
}

func (s *revisionWrite) stage(m zws.Message) bool {
	if m.Opcode != zws.OpBinary || len(m.Payload) != 2 || m.Payload[0] == 0 || s.staged.id != 0 || s.held.id != 0 {
		return false
	}
	s.staged = edit{m.Payload[0], m.Payload[1]}
	return true
}

func (s *revisionWrite) commit(granted, reserved bool) bool {
	if s.staged.id == 0 || !reserved || !granted {
		return false
	}
	s.revision += s.staged.delta
	s.held = editReply{s.staged.id, s.revision}
	s.staged = edit{}
	return true
}

type receiptCollector struct {
	payload [2]byte
	origin  wsurex.Session
	value   editReply
	ticket  zws.Ticket
	result  zws.Result
}

// Retry the same committed value. The old ticket can outlive the work cell.
func (s *revisionWrite) disclose(server wsurex.Session, granted bool, collector *receiptCollector) (bool, error) {
	if s.held.id == 0 || collector.value.id != 0 || !granted {
		return false, nil
	}
	value := s.held
	collector.payload = [2]byte{value.id, value.revision}
	tk, err := server.Send(zws.OpBinary, collector.payload[:])
	if err != nil {
		return false, err
	}
	*collector = receiptCollector{origin: server, value: value, ticket: tk}
	s.held = editReply{}
	return true, nil
}

func (c *receiptCollector) settle() bool {
	result, live := c.ticket.Observe()
	if !live || !result.Done || !result.Released {
		return false
	}
	c.result = result
	if c.ticket.Return() != nil {
		panic("ticket already returned")
	}
	c.ticket = zws.Ticket{}
	if result.Err == nil {
		*c = receiptCollector{}
	}
	return true
}

// Two edits share a WebSocket. Each matching receipt ends one local role.
// The transport closes only after both exchanges have finished.
func ExampleSession_Send() {
	f := newEditPair(true)
	f.open()
	for _, change := range []edit{{17, 3}, {18, 5}} {
		f.start(change, 10, 20)
		f.publish(f.held)
		f.service(f.now+1, false)
		result := f.history.Observe().Right
		if result.verdict == answered {
			fmt.Println(result.key, result.value.revision)
		}
	}
	f.close()
	// Output:
	// 17 10
	// 18 15
}
