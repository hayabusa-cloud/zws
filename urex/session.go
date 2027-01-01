// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex

import (
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
)

// Publication is permanent for this generation, including while closing.
// Revocation and outstanding parent tickets have independent lifetimes.
type sessionPhase uint8

const (
	sessionFree sessionPhase = iota
	clientOpening
	serverPending
	published
)

type session struct {
	core                  *zws.Conn
	stream                zh2.StreamRef
	endpoint              urex.Endpoint
	generation            uint64
	slot                  uint16
	phase                 sessionPhase
	inputEnd, revoked     bool
	parentEOF, waiting    bool
	visited               bool // serviced in this manual pass
	input, protocol       []byte
	inputStart, pending   int // unread bytes start at inputStart and wrap at len(input)
	response              [2]zh2.Header
	opening, outputTicket zh2.Ticket
	out                   zws.Output
	deadline              time.Time
}

// Apply END_STREAM only after consuming the last buffered byte.
func (s *session) atInputEnd() bool { return s.inputEnd && s.pending == 0 }

// Session identifies one established WebSocket on its HTTP/2 stream. Copies
// refer to the same session. Send, Ping and Close check that identity on each
// call. Use the handle on the binding's serialized owner.
type Session struct {
	binding    *Binding
	generation uint64
	slot       int
}

func (s Session) lookup() *session {
	if s.binding == nil || s.binding.stopping {
		return nil
	}
	x := &s.binding.sessions[s.slot]
	// The stream expires with its parent. Abort closes the core before
	// callbacks run, even if the driver still has tickets to collect.
	if x.phase != published || x.generation != s.generation || !x.stream.Valid() {
		return nil
	}
	// An open connection at EOF can no longer receive a peer Close.
	// Stop commands while the driver settles earlier writes.
	phase := x.core.Phase()
	if phase == zws.WsPhaseClosed || x.atInputEnd() && phase == zws.WsPhaseOpen {
		return nil
	}
	return x
}

// Valid reports whether the session is live. A closing session can remain
// valid even though [Session.Send] and [Session.Ping] reject new commands.
// An open session becomes stale as soon as input ends without a peer Close,
// even before OnClose runs.
func (s Session) Valid() bool { return s.lookup() != nil }

// Send admits one text or binary message under [zws.Conn.Send]'s contract.
// It returns [zws.ErrStale] if the session is no longer live.
func (s Session) Send(opcode uint8, payload []byte) (zws.Ticket, error) {
	if x := s.lookup(); x != nil {
		return x.core.Send(opcode, payload)
	}
	return zws.Ticket{}, zws.ErrStale
}

// Ping queues a Ping whose ticket counts local transmission. A peer Pong is
// reported separately. A stale session returns [zws.ErrStale].
func (s Session) Ping(payload []byte) (zws.Ticket, error) {
	if x := s.lookup(); x != nil {
		return x.core.Ping(payload)
	}
	return zws.Ticket{}, zws.ErrStale
}

// Close starts this session's close handshake with [zws.Conn.Close].
// It returns [zws.ErrStale] if the session is no longer live.
func (s Session) Close(code uint16, reason []byte, deadline time.Time) error {
	if x := s.lookup(); x != nil {
		return x.core.Close(code, reason, deadline)
	}
	return zws.ErrStale
}

// Subprotocol returns the selected application protocol, or nil if none was
// selected or the session is no longer live. The bytes are read-only and
// borrowed for the lifetime of this session. Copy them to retain the name.
func (s Session) Subprotocol() []byte {
	x := s.lookup()
	if x == nil || len(x.protocol) == 0 {
		return nil
	}
	return x.protocol[:len(x.protocol):len(x.protocol)]
}

// Core borrows the live protocol core, or returns nil for a stale session.
// Retain the Session for later commands because another session can reuse the core.
func (s Session) Core() *zws.Conn {
	x := s.lookup()
	if x == nil {
		return nil
	}
	return x.core
}

// Stream returns the exact parent stream while this session is live.
func (s Session) Stream() zh2.StreamRef {
	x := s.lookup()
	if x == nil {
		return zh2.StreamRef{}
	}
	return x.stream
}

// Session returns the current handle for an established core.
func (b *Binding) Session(c *zws.Conn) (Session, bool) {
	if b.occupied.root == 0 {
		return Session{}, false
	}
	// A miss and a one-slot binding both select slot zero. Check the
	// exact core before borrowing the current generation.
	i := b.cores[c]
	s := &b.sessions[i]
	if s.core != c || s.phase != published {
		return Session{}, false
	}
	h := Session{b, s.generation, int(i)}
	return h, h.Valid()
}

func (b *Binding) allocate(role zws.Role) (*session, error) {
	for i := range b.occupied.vacant {
		s := &b.sessions[i]
		if s.generation == ^uint64(0) || !s.core.Retired() {
			continue
		}
		if err := s.core.Reuse(role); err != nil {
			return nil, err
		}
		b.occupied.add(i)
		s.generation++
		s.phase = clientOpening
		if role == zws.ServerRole {
			s.phase = serverPending
		}
		return s, nil
	}
	if role == zws.ClientRole && b.opts.Core.Wake != nil {
		b.openBlocked = true
	}
	return nil, iox.ErrWouldBlock
}

// Drop all per-stream references while preserving the provisioned storage
// and generation. All parent tickets must have been returned.
func (s *session) release() {
	*s = session{core: s.core, slot: s.slot, generation: s.generation, input: s.input, protocol: s.protocol[:0]}
}

// An unpublished core has no WebSocket commands or borrowed output. Revoke it
// before settling its close notification so releasing the slot issues no wake.
func (s *session) discardOpening(err error) {
	s.core.Revoke(err)
	s.core.Abort(err)
	s.release()
}

// A closing child can still own the last DATA result or an ordered input
// end. Remember the clean parent end across notification and parent reuse.
// Closing already rejects new sends. Only owner service may finish the child.
func (s *session) preserveEnd() bool {
	if !s.parentEOF && s.core.Phase() == zws.WsPhaseClosing {
		c := s.stream.Connection()
		s.parentEOF = c.Closed() && c.Err() == nil
	}
	return s.parentEOF
}

func (b *Binding) fail(s *session, err error) {
	if s.revoked {
		return
	}
	s.revoked = true
	s.core.Abort(err)
	_ = s.stream.Reset(zh2.ErrCodeCancel)
	if s.phase != published && b.opts.OnOpenError != nil {
		b.opts.OnOpenError(s.stream, err)
	}
	b.Wake()
}
