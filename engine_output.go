// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"slices"
	"time"
	"unicode/utf8"

	"code.hybscloud.com/iox"
)

type outputState struct {
	live, accepted, close, end bool
	serial                     uint64
	command, pos               int
	data                       []byte
}

// Send atomically copies and encodes one complete data message. An error admits
// nothing. After success, retrying sends the message twice. The payload must
// fit both MaxMessage and SendBytes. Once exposed, the frame and its header
// must finish before a subsequent control frame can enter the wire.
func (c *Conn) Send(opcode uint8, payload []byte) (Ticket, error) {
	if opcode != OpText && opcode != OpBinary || opcode == OpText && !utf8.Valid(payload) {
		return Ticket{}, ErrProtocolViolation
	}
	return c.send(opcode, payload)
}

// Ping admits a bounded control frame. Its ticket reports local transmission;
// OnPong independently reports a peer response. No heartbeat timer is hidden.
func (c *Conn) Ping(payload []byte) (Ticket, error) {
	if len(payload) > 125 {
		return Ticket{}, ErrPayloadLimit
	}
	return c.send(OpPing, payload)
}

func (c *Conn) send(opcode uint8, payload []byte) (Ticket, error) {
	if c.phase != WsPhaseOpen {
		return Ticket{}, ErrClosed
	}
	if len(payload) > c.opts.MaxMessage || len(payload) > c.opts.SendBytes {
		return Ticket{}, ErrPayloadLimit
	}
	if err := c.check(false, Chunk{opcode, slices.Clip(payload), true, true}); err != nil {
		return Ticket{}, err
	}
	i := int(c.freeFrom)
	for i < len(c.commands) && (c.commands[i].used || c.commands[i].generation == ^uint64(0)) {
		i++
	}
	if i == len(c.commands) || c.admitted == ^uint64(0) {
		return Ticket{}, iox.ErrWouldBlock
	}
	key, err := c.mask()
	if err != nil {
		return Ticket{}, err
	}
	x := &c.commands[i]
	data, gen := x.data[:FrameSize(len(payload), c.role == ClientRole)], x.generation+1
	EncodeFrame(data, true, opcode, c.role == ClientRole, key, payload)
	c.admitted++
	*x = sendSlot{data: data, generation: gen, used: true, header: len(data) - len(payload)}
	// Every lower slot is occupied or exhausted until a ticket is returned.
	link := uint16(i + 1)
	c.freeFrom = link
	if c.tail == 0 {
		c.head = link
	} else {
		c.commands[c.tail-1].next = link
	}
	c.tail = link
	c.wake()
	return Ticket{c, c.generation, gen, i}, nil
}

func (c *Conn) mask() ([4]byte, error) {
	if c.role == ClientRole {
		return c.opts.Mask()
	}
	return [4]byte{}, nil
}

// Close starts the close handshake and retains its first nonzero deadline.
// It cancels unexposed Send/Ping commands but finishes an already exposed frame.
// CloseNoStatus sends an empty close payload. The binding must continue input
// and output until closed.
func (c *Conn) Close(code uint16, reason []byte, deadline time.Time) error {
	if c.phase == WsPhaseClosed {
		return ErrClosed
	}
	if c.closeRequested {
		c.SetDeadline(deadline)
		return nil
	}
	var p [125]byte
	data, err := EncodeClosePayload(p[:0], code, reason)
	if err != nil {
		return err
	}
	// Cancellation callbacks can observe the deadline and call Close again.
	c.deadline = deadline
	c.queueClose(data)
	c.settleClose(true)
	return nil
}
func (c *Conn) queueClose(p []byte) {
	c.phase = WsPhaseClosing
	c.closeRequested, c.closePending = true, true
	c.closeN = copy(c.closePayload[:], p)
}

// Output is one immutable wire frame or an EOF-only record, with one progress cursor.
// Serialize all alias use. Call [Output.Advance] or [Output.Settle] only after
// the transport releases the bytes. Accepted output cannot be withdrawn or replayed.
type Output struct {
	conn           *Conn
	parent, serial uint64
}

func (o Output) lookup() *outputState {
	if o.conn == nil || o.parent != o.conn.generation || !o.conn.out.live || o.serial != o.conn.out.serial {
		return nil
	}
	return &o.conn.out
}

// Bytes returns the immutable unsent suffix, or nil for a stale output.
func (o Output) Bytes() []byte {
	x := o.lookup()
	if x == nil {
		return nil
	}
	return x.data[x.pos:len(x.data):len(x.data)]
}

// End reports whether completing this output must end the local tunnel side.
// Bytes may be empty when peer Close arrives after local Close transmission.
func (o Output) End() bool { x := o.lookup(); return x != nil && x.end }

// Accept records lower admission; repeated calls are idempotent.
func (o Output) Accept() error {
	x := o.lookup()
	if x == nil {
		return ErrStale
	}
	if o.conn.phase == WsPhaseClosed && !x.accepted {
		return ErrClosed
	}
	x.accepted = true
	return nil
}

// Advance records n additional wire bytes, including progress reported with
// an error. Wait for the transport to release the borrowed bytes first.
// [iox.ErrWouldBlock] and [iox.ErrMore] keep the output live even when no
// bytes remain. Report the final result on that same output with [Output.Settle].
//
// A terminal write error closes the connection and completes the associated
// ticket with that error. [Conn.Err] preserves any earlier close cause.
// Advance returns nil when it has recorded a terminal write error.
func (o Output) Advance(n int, err error) error {
	return o.advance(n, err, false)
}

// Settle records n additional wire bytes from a completed transport write.
// A successful short write leaves the suffix in [Output.Bytes]. Any non-nil
// error closes the connection and completes the ticket with that error, even
// if it matches [iox.ErrWouldBlock] or [iox.ErrMore]. Settle returns nil
// once it records the result.
func (o Output) Settle(n int, err error) error {
	return o.advance(n, err, true)
}

func (o Output) advance(n int, err error, settled bool) error {
	x := o.lookup()
	if x == nil {
		return ErrStale
	}
	if n < 0 || n > len(x.data)-x.pos {
		return ErrTransition
	}
	if n > 0 {
		x.accepted = true
	}
	x.pos += n
	if x.command >= 0 {
		o.conn.commands[x.command].written = x.pos
	}
	// A direct ErrMore can accompany the last byte. Avoid the wrapper
	// search for this common case while preserving the original signal.
	if !settled && err != nil && (err == iox.ErrMore || err == iox.ErrWouldBlock || iox.IsSemantic(err)) {
		return err
	}
	fatal := err != nil
	if !fatal && x.pos < len(x.data) {
		return err
	}
	c, i, close, end := o.conn, x.command, x.close, x.end
	*x = outputState{serial: x.serial}
	if fatal {
		// OnComplete may return its slot and immediately issue another command.
		c.Revoke(err)
	}
	if i >= 0 {
		if !fatal && c.phase == WsPhaseClosed {
			err = c.err
			if err == nil {
				err = ErrClosed
			}
		}
		c.complete(i, err)
	}
	if fatal {
		c.Abort(err)
	} else {
		c.closeSent = c.closeSent || close
		c.outputEnded = c.outputEnded || end
		c.maybeClosed()
	}
	c.wake()
	return nil
}

// NextOutput selects a frame or ordered EOF, prioritizing Close/Pong between application
// frames. Repeated calls return the same outstanding output. Empty work or
// unavailable client entropy returns ErrWouldBlock without a polling loop.
func (c *Conn) NextOutput() (Output, error) {
	if c.out.live {
		return Output{c, c.generation, c.out.serial}, nil
	}
	if c.phase == WsPhaseClosed {
		return Output{}, ErrClosed
	}
	serial := c.out.serial + 1
	if serial == 0 {
		c.Abort(ErrClosed)
		return Output{}, ErrClosed
	}
	x := outputState{live: true, serial: serial, command: -1}
	if c.closeSent && c.closeReceived && !c.outputEnded {
		x.end = true
	} else if c.closePending || c.pongPending {
		key, err := c.mask()
		if err != nil {
			return Output{}, err
		}
		op, p := uint8(OpPong), c.pong[:c.pongN]
		if c.closePending {
			op, p, x.close, x.end = OpClose, c.closePayload[:c.closeN], true, c.closeReceived
		}
		n := EncodeFrame(c.control[:], true, op, c.role == ClientRole, key, p)
		x.data = c.control[:n]
		if x.close {
			c.closePending = false
		} else {
			c.pongPending = false
		}
	} else {
		if c.head == 0 {
			return Output{}, iox.ErrWouldBlock
		}
		x.command = int(c.head - 1)
		c.head = c.commands[x.command].next
		if c.head == 0 {
			c.tail = 0
		}
		x.data = c.commands[x.command].data
	}
	c.out = x
	return Output{c, c.generation, serial}, nil
}
