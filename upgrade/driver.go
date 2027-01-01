// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package upgrade

import (
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/upgrade/internal/handshake"
)

// Stop admission before the runtime disconnects the first endpoint.
// The driver still owes settlement for all previously admitted work.
func (b *Binding) stop() { b.stopping = true }

func (b *Binding) step(now time.Time, stopping bool) urex.DriverState {
	var state urex.DriverState
	b.lastWait = nil
	// Finalization can precede this visit. Abort checks the original
	// endpoint generation, and the refusal still belongs to that endpoint.
	for _, e := range b.rejected {
		_ = b.stream.Abort(e)
		if fn := b.opts.OnOpenError; fn != nil {
			fn(e, zws.ErrClosed)
		}
	}
	b.rejected = b.rejected[:0]
	for link := &b.active; *link != nil; {
		s := *link
		fresh := b.firstFresh()
		b.service(s, now, stopping)
		if s.failure != nil || s.published && s.core.Phase() == zws.WsPhaseClosed {
			if b.retire(s) {
				*link = s.next
				// A core that exhausted its generation cannot be reused.
				reusable := !s.published || s.core.Reuse(zws.ServerRole) == nil
				s.exchange = exchange{}
				s.opening.Reset()
				if reusable {
					s.next, b.free = b.free, s
				}
				continue
			}
		} else {
			deadline := s.deadline
			if s.published {
				deadline = s.core.Deadline()
				if deadline.IsZero() && s.core.Phase() == zws.WsPhaseClosing {
					// A callback in this turn may have just requested Close.
					deadline = time.Now().Add(b.opts.CloseTimeout)
					s.core.SetDeadline(deadline)
				}
				state.Ready = state.Ready || len(s.input) > 0
			}
			if !deadline.IsZero() && (state.Deadline.IsZero() || deadline.Before(state.Deadline)) {
				state.Deadline = deadline
			}
		}
		// Move this waiter past only earlier non-waiters. The unvisited
		// suffix still starts at link and callbacks can see the whole list.
		if b.lastWait == s && link != fresh {
			*link = s.next
			s.next, *fresh = *fresh, s
			continue
		}
		link = &s.next
	}
	state.Retired = stopping && b.active == nil
	return state
}

func (b *Binding) service(s *resident, now time.Time, stopping bool) {
	if stopping && s.failure == nil {
		s.failure = zws.ErrClosed
	}
	if s.failure != nil {
		return
	}
	if s.published {
		if s.core.Phase() == zws.WsPhaseClosing {
			// Another driver may have used the remaining time since the
			// turn began. Either end can complete the handshake below.
			if s.inputEOF && s.outputEOF {
				now = time.Now()
			}
			s.core.Tick(now)
		}
		if s.core.Phase() == zws.WsPhaseClosed {
			return
		}
	} else if s.expireOpening(now) {
		return
	}
	if s.ending && s.outputEOF && s.output != (zws.Output{}) {
		// The native owner can finalize immediately after its second end.
		// This last local settlement needs no new transport permission.
		_ = s.output.Settle(0, nil)
		s.output = zws.Output{}
	}
	if s.receipt != (urex.Receipt{}) {
		if !b.permit(s) {
			return
		}
		if r, ok := s.collect(); ok {
			b.returnedCredit()
			if s.published {
				b.advance(s, r)
			} else {
				b.finishOpening(s, r.Err)
			}
		}
	}
	if s.failure != nil {
		return
	}
	if !s.published {
		if s.receipt == (urex.Receipt{}) {
			b.opening(s)
		}
		return
	}
	if len(s.input) > 0 && s.core.Phase() != zws.WsPhaseClosed {
		if !b.permit(s) {
			return
		}
		// Input fixes terminal errors on the core and retains incomplete
		// frame state. Only the exact unconsumed bytes need another turn.
		n, _ := s.core.Input(s.input, b.opts.Quantum)
		b.consume(s, n)
	}
	if s.inputEOF && len(s.input) == 0 {
		s.core.InputEnd()
	}
	if s.failure == nil && s.core.Phase() != zws.WsPhaseClosed && !s.ending && s.receipt == (urex.Receipt{}) {
		b.write(s)
	}
}

// A policy check may synchronously invoke FinalizeConn.
func (b *Binding) permit(s *resident) bool {
	if err := b.opts.Check(s.endpoint, urex.ResumeFrontier); err != nil {
		s.failure = err
		return false
	}
	return !s.detached
}

// Input loans and output records draw from the same reservation pool.
// A release after a refused visit makes another sweep worthwhile.
func (b *Binding) returnedCredit() {
	if b.lastWait != nil {
		b.Wake()
	}
}

func (b *Binding) consume(s *resident, n int) {
	s.input = s.input[n:]
	if len(s.input) == 0 && s.loan.Data() != nil {
		s.input = nil
		_ = s.loan.Return()
		s.loan = urex.InputLoan{}
		b.returnedCredit()
	}
}

// The deadline can pass during a permission check or callback. Use a fresh
// clock reading before Accept, each response attempt and publication.
func (s *resident) expireOpening(now time.Time) bool {
	if now.Before(s.deadline) {
		return false
	}
	s.failure = zws.ErrDeadline
	return true
}

func (b *Binding) finishOpening(s *resident, err error) {
	if err != nil {
		s.failure = err
		return
	}
	if s.expireOpening(time.Now()) {
		return
	}
	if s.rejection != nil {
		s.failure = s.rejection
		return
	}
	s.published = true
	s.live = b
	s.response = nil
	if fn := b.opts.OnOpen; fn != nil {
		fn(Session{s, s.endpoint})
	}
}

func (b *Binding) opening(s *resident) {
	if s.response == nil {
		if len(s.input) != 0 && !b.permit(s) {
			return
		}
		n, status := s.opening.Read(s.input)
		b.consume(s, n)
		if status == handshake.Incomplete {
			if s.inputEOF {
				s.failure = ErrOpening
			}
			return
		}
		var name string
		if status == handshake.Valid {
			if b.opts.Accept == nil {
				status = handshake.Forbidden
			} else {
				if s.expireOpening(time.Now()) {
					return
				}
				name, s.rejection = b.opts.Accept(s.endpoint, s.opening.Request)
				if s.rejection != nil {
					status = handshake.Forbidden
				}
			}
		}
		s.response, status = s.opening.Prepare(status, name)
		if status != handshake.Valid && s.rejection == nil {
			s.rejection = ErrOpening
		}
	}
	// Keep the immutable decision across pressure. A retry rechecks authority
	// and the original deadline without invoking Accept a second time.
	if !b.permit(s) || s.expireOpening(time.Now()) {
		return
	}
	b.send(s, s.response)
}

// send transfers exactly one record. Only success consumes the sealed record.
func (b *Binding) send(s *resident, p []byte) bool {
	// Every nonempty offer needs the same one-block reservation. Credit
	// returned later in this sweep belongs to the earliest waiter.
	if b.lastWait != nil {
		b.lastWait = s
		return false
	}
	draft, err := b.stream.Borrow(s.endpoint, len(p))
	if err == nil {
		copy(draft.Bytes(0), p)
		record, e := draft.Commit(len(p))
		if e != nil {
			_ = draft.Abort()
			s.failure = e
			return false
		}
		s.receipt, err = b.stream.TrySend(s.endpoint, record)
		if err == nil {
			return true
		}
		_ = record.Return()
	}
	if iox.IsWouldBlock(err) {
		b.lastWait = s
	} else {
		s.failure = err
	}
	return false
}

func (s *resident) collect() (urex.SendResult, bool) {
	r, ok := s.receipt.Observe()
	if !ok || !r.Done || !r.Released {
		return urex.SendResult{}, false
	}
	_ = s.receipt.Return()
	s.receipt = urex.Receipt{}
	return r, true
}

func (b *Binding) write(s *resident) {
	out, err := s.core.NextOutput()
	if err != nil {
		return
	}
	s.output = out
	if !b.permit(s) {
		return
	}
	p := out.Bytes()
	if len(p) == 0 {
		b.endOutput(s)
		return
	}
	if b.send(s, p[:min(recordBytes, len(p))]) {
		_ = out.Accept()
	}
}

func (b *Binding) advance(s *resident, r urex.SendResult) {
	// The last Close byte and the transport half-close settle separately.
	if r.Err == nil && s.output.End() && r.Written == len(s.output.Bytes()) {
		_ = s.output.Advance(r.Written, iox.ErrMore)
		b.endOutput(s)
		return
	}
	_ = s.output.Settle(r.Written, r.Err)
	if len(s.output.Bytes()) == 0 {
		s.output = zws.Output{}
	}
}

func (b *Binding) endOutput(s *resident) {
	s.ending = true
	if err := b.stream.End(s.endpoint, urex.Output); err != nil {
		s.failure = err
	}
}

func (b *Binding) retire(s *resident) bool {
	cause := s.failure
	if cause == nil && s.published {
		cause = s.core.Err()
	}
	// Retirement is final even when the cause wraps an iox retry signal.
	if cause == nil {
		cause = zws.ErrClosed
	}
	if s.published {
		s.core.Abort(cause)
	}
	if !s.detached {
		_ = b.stream.Abort(s.endpoint)
	}
	b.consume(s, len(s.input))
	if s.receipt != (urex.Receipt{}) {
		r, ok := s.collect()
		if !ok {
			return false
		}
		b.returnedCredit()
		if s.published {
			// Preserve the write failure on the ticket. A successful
			// record can still leave an unsent frame suffix at shutdown.
			err := r.Err
			if err == nil {
				err = cause
			}
			_ = s.output.Settle(r.Written, err)
			s.output = zws.Output{}
		}
	}
	if s.published {
		if s.output != (zws.Output{}) {
			_ = s.output.Settle(0, cause)
			s.output = zws.Output{}
		}
		return s.core.Retired()
	}
	if fn := b.opts.OnOpenError; fn != nil {
		fn(s.endpoint, cause)
	}
	return true
}
