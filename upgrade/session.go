// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package upgrade

import (
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/upgrade/internal/handshake"
)

type resident struct {
	next    *resident
	core    *zws.Conn
	opening handshake.Opening
	exchange
}

// A slot can serve another endpoint only after the old exchange has settled.
type exchange struct {
	live                        *Binding // session access can end before a published exchange settles
	endpoint                    urex.Endpoint
	conn                        urex.Conn
	deadline                    time.Time
	response                    []byte
	rejection, failure          error
	published, detached         bool
	input                       []byte
	loan                        urex.InputLoan
	receipt                     urex.Receipt
	output                      zws.Output
	inputEOF, outputEOF, ending bool
}

// Session identifies one established server WebSocket. Copies share the same
// admission. Keep the handle for later commands on the serialized owner.
type Session struct {
	slot     *resident
	endpoint urex.Endpoint
}

func (s Session) lookup() *resident {
	x := s.slot
	if x == nil || x.live == nil || x.live.stopping || x.endpoint != s.endpoint || x.core.Phase() == zws.WsPhaseClosed {
		return nil
	}
	return x
}

// Endpoint returns the exact admission while this session is live.
func (s Session) Endpoint() urex.Endpoint {
	if s.Valid() {
		return s.endpoint
	}
	return urex.Endpoint{}
}

// Session finds the current session for a core borrowed in a callback.
func (b *Binding) Session(c *zws.Conn) (Session, bool) {
	for x := b.active; x != nil; x = x.next {
		if x.core == c {
			s := Session{x, x.endpoint}
			if s.Valid() {
				return s, true
			}
			break
		}
	}
	return Session{}, false
}

// Valid reports whether the session is live. A closing session can remain
// valid even though [Session.Send] and [Session.Ping] reject new commands.
// Input loss or unexpected EOF makes an open session stale before OnClose.
// All sessions become stale when the runtime notifies the binding of
// shutdown, before disconnect callbacks.
func (s Session) Valid() bool { return s.lookup() != nil }

// Send admits one text or binary message under [zws.Conn.Send]'s contract.
// It returns [zws.ErrStale] if the session has retired.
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
	if x == nil || len(x.opening.Protocol) == 0 {
		return nil
	}
	return x.opening.Protocol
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
