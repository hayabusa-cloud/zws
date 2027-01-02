// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex

import (
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
)

// The runtime announces shutdown before it runs the first cleanup step.
func (b *Binding) stop() { b.stopping = true }

// Step services bounded work, or forces cleanup when stopping. The mounted
// Driver calls it automatically. A manually driven H2 core may call Step on
// the same owner, using its Ready/Deadline result to arrange the next call.
// The first manual step with an opening pending starts its timeout, including
// openings admitted by callbacks during that step. Call Step before feeding
// more headers when the returned deadline is due.
// Ready requests another manual turn if a parent ticket completes after
// collection or a callback queues work after the session's turn to send.
// This includes work queued by OnOpen when a response retry succeeds.
// Each session gets at most one visit per call.
//
// The first stopping call permanently closes WebSocket admission and
// invalidates session handles before cleanup callbacks run. Keep returning
// completed tickets and calling Step until it reports Retired. The parent
// can still serve ordinary HTTP requests.
func (b *Binding) Step(now time.Time, stopping bool) urex.DriverState {
	if stopping {
		b.stop()
	}
	state := urex.DriverState{Retired: b.stopping}
	b.opened = 0
	// Return every available ticket before a sender can reclaim capacity.
	// Each occupied slot occurs once, with previous refusals first.
	work, n := b.waiting[:cap(b.waiting)], len(b.waiting)
	// A completion callback may have filled a later slot in this pass.
	for i := b.occupied.next(0); i >= 0; i = b.occupied.next(i + 1) {
		s := &b.sessions[i]
		b.settle(s, now)
		if len(b.sessions) == 1 {
			// A single session needs no offer queue.
			b.visit(s, now, &state)
			break
		}
		if !s.waiting {
			work[n] = s.slot
			n++
		}
	}
	// Compact in place. A grant leaves the queue, so a continuously busy
	// sibling's next command joins behind every offer still waiting.
	kept := 0
	for _, i := range work[:n] {
		s := &b.sessions[i]
		s.waiting = b.visit(s, now, &state)
		if b.parent == nil {
			s.visited = s.phase != sessionFree
		}
		if s.waiting {
			work[kept] = i
			kept++
		}
	}
	b.waiting = b.waiting[:kept]
	if b.opened != 0 {
		b.scheduleOpenings(now, &state)
	}
	state.Ready = state.Ready || b.revisit
	b.collected, b.revisit = 0, false
	return state
}

// A callback can open a stream after its slot was skipped. Account for
// these openings without visiting a session twice or issuing more commands.
func (b *Binding) scheduleOpenings(now time.Time, state *urex.DriverState) {
	for i := range b.occupied.each {
		if i >= int(b.opened) {
			break
		}
		s := &b.sessions[i]
		if s.phase != clientOpening || s.visited {
			continue
		}
		state.Retired = false
		if s.revoked {
			// A synchronous reset can leave a completed ticket to collect.
			state.Ready = true
			continue
		}
		s.deadline = now.Add(b.opts.OpenTimeout)
		scheduleDeadline(state, s.deadline)
	}
}

// Offer at most one parent command per visit. Only a refused response
// or DATA command keeps its position for the next turn.
func (b *Binding) visit(s *session, now time.Time, state *urex.DriverState) bool {
	waiting := false
	if s.core.Phase() != zws.WsPhaseClosed {
		switch {
		case s.phase != published:
			b.retryOpening(s, now)
			waiting = s.phase == serverPending && !s.revoked
		case s.parentEOF:
			// Only input already owned through END_STREAM can still arrive.
			if s.inputEnd {
				b.read(s, now, state)
			}
			if !s.inputEnd && s.core.Phase() != zws.WsPhaseClosed {
				b.fail(s, zws.ErrAbnormal)
			}
		default:
			if s.pending != 0 || s.inputEnd || s.core.Phase() == zws.WsPhaseClosing {
				b.read(s, now, state)
			}
			if s.core.Phase() != zws.WsPhaseClosed && s.outputTicket == (zh2.Ticket{}) {
				waiting = b.write(s)
			}
		}
	}
	// A sibling's callback can abort this core after its tickets settle.
	// Resolve the exact parent stream before releasing its identity.
	if s.core.Phase() == zws.WsPhaseClosed {
		if err := s.core.Err(); err != nil {
			b.fail(s, err)
		}
		if b.retire(s) {
			// A ticket wake can precede slot release. Only now can a
			// blocked opening reuse the slot. Wake the application once.
			if b.openBlocked {
				b.openBlocked = false
				b.opts.Core.Wake()
			}
			return false
		}
	}
	state.Retired = false
	deadline := s.core.Deadline()
	if s.phase != published && !s.revoked {
		deadline = s.deadline
	}
	if !deadline.IsZero() {
		scheduleDeadline(state, deadline)
	}
	return waiting
}

func scheduleDeadline(state *urex.DriverState, deadline time.Time) {
	if state.Deadline.IsZero() || deadline.Before(state.Deadline) {
		state.Deadline = deadline
	}
}

// zh2 copies DATA on admission. Keep the WebSocket output cursor until
// the final byte count is known, then advance it once before ticket return.
func (b *Binding) settle(s *session, now time.Time) {
	if (b.stopping || s.stream.Connection().Closed()) && !s.preserveEnd() {
		b.fail(s, zws.ErrAbnormal)
	}
	if s.opening != (zh2.Ticket{}) {
		if r, ok := s.opening.Observe(); ok && r.Done {
			_ = s.opening.Return()
			b.tickets.remove(s.opening, s.openingLink())
			s.opening = zh2.Ticket{}
			if r.Err != nil {
				b.fail(s, r.Err)
			}
		}
	}
	// Mark the slot before Settle can run callbacks. No callback runs
	// between this mark and Observe. The mounted driver retains its own wakes.
	if b.parent == nil {
		s.visited = false
		b.collected = s.slot + 1
	}
	if s.outputTicket != (zh2.Ticket{}) {
		if r, ok := s.outputTicket.Observe(); ok && r.Done && r.Released {
			// Advancing the final DATA can complete the close handshake.
			if s.core.Phase() == zws.WsPhaseClosing && s.out.End() && r.Err == nil {
				s.core.Tick(b.decisionTime(now))
			}
			_ = s.out.Settle(r.Written, r.Err)
			_ = s.outputTicket.Return()
			b.tickets.remove(s.outputTicket, s.outputLink())
			s.outputTicket = zh2.Ticket{}
			s.out = zws.Output{}
		}
	}
}

func (b *Binding) retryOpening(s *session, now time.Time) {
	if s.deadline.IsZero() {
		s.deadline = now.Add(b.opts.OpenTimeout)
	}
	// Check before the send guard can reject an already expired opening.
	retry := s.phase == serverPending
	if retry {
		now = b.decisionTime(now)
	}
	if !now.Before(s.deadline) {
		b.fail(s, zws.ErrDeadline)
	} else if retry {
		b.respond(s)
		// The response used this visit's command. Close from OnOpen
		// still starts its timer during this visit.
		if s.core.Phase() == zws.WsPhaseClosing {
			b.tickClose(s, now)
		}
	}
}

// End belongs after the last byte, including a suffix retained across visits.
func (b *Binding) read(s *session, now time.Time, state *urex.DriverState) {
	if s.pending > 0 {
		first := min(s.pending, len(s.input)-s.inputStart)
		n, err := s.core.InputPair(s.input[s.inputStart:s.inputStart+first], s.input[:s.pending-first], b.opts.Quantum)
		s.pending -= n
		s.inputStart += n
		if s.pending == 0 {
			s.inputStart = 0
		} else if s.inputStart >= len(s.input) {
			s.inputStart -= len(s.input)
		}
		if failed(err) {
			b.fail(s, err)
		} else if s.pending > 0 {
			state.Ready = true
		}
	}
	if s.core.Phase() == zws.WsPhaseClosing {
		b.tickClose(s, now)
	}
	if s.atInputEnd() {
		s.core.InputEnd()
		s.inputEnd = false
	}
}

func (b *Binding) tickClose(s *session, now time.Time) {
	if s.core.Deadline().IsZero() {
		s.core.SetDeadline(b.decisionTime(now).Add(b.opts.CloseTimeout))
		return
	}
	if s.atInputEnd() {
		// Ordered EOF can complete the handshake.
		now = b.decisionTime(now)
	}
	s.core.Tick(now)
}

// Mounted drivers share the round's start time. Earlier work can consume
// the remaining interval. A manual owner supplies one time for the turn.
func (b *Binding) decisionTime(now time.Time) time.Time {
	if b.parent != nil {
		return time.Now()
	}
	return now
}

// Settle accepted DATA before discarding any remaining output. Application
// tickets can delay reuse even after both parent tickets have been returned.
func (b *Binding) retire(s *session) bool {
	if s.outputTicket != (zh2.Ticket{}) {
		return false
	}
	if out, err := s.core.NextOutput(); err == nil {
		_ = out.Settle(0, zws.ErrClosed)
	}
	if s.opening != (zh2.Ticket{}) || !s.core.Retired() {
		return false
	}
	b.streams.remove(s.stream, int(s.slot))
	b.occupied.remove(int(s.slot))
	s.release()
	return true
}

// The core is live on entry. A mask provider can itself return ErrClosed.
func (b *Binding) write(s *session) bool {
	out, err := s.core.NextOutput()
	if err != nil {
		if failed(err) {
			b.fail(s, err)
		}
		return false
	}
	p := out.Bytes()
	n := writeSize(len(p), b.opts.WriteBytes)
	t, err := s.stream.SendData(p[:n], out.End() && n == len(p))
	if err != nil {
		if failed(err) {
			b.fail(s, err)
			// No parent ticket will report this refusal. Settle the exposed
			// frame with its original error and no additional bytes.
			_ = out.Settle(0, err)
			return false
		}
		return true
	}
	_ = out.Accept()
	s.out, s.outputTicket = out, t
	b.tickets.add(t, s.outputLink())
	return false
}

// writeSize chooses the next prefix of one immutable WS output. The parent
// emits up to DefaultMaxFrameSize bytes per DATA frame. End a command on that
// boundary when the remaining bytes still fit in the same number of commands.
func writeSize(remaining, limit int) int {
	if remaining <= limit {
		return remaining
	}
	aligned := limit - limit%zh2.DefaultMaxFrameSize
	if aligned > 0 && aligned < limit && (remaining-1)%limit < aligned {
		return aligned
	}
	return limit
}
