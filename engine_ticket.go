// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import "code.hybscloud.com/iox"

type sendSlot struct {
	data            []byte
	generation      uint64
	next            uint16
	used, done      bool
	written, header int
	err             error
}

// Result tracks a local [Conn.Send] or [Conn.Ping]. Released is true as soon
// as the call succeeds because the connection copies the caller's payload.
// The transport may still be writing the frame.
//
// Written counts payload bytes. WireWritten also includes the frame header
// and any masking key. Both counts include progress reported with an error.
// Once Done is true, the counts and Err are final. A peer reply is a separate
// event, and the write error can differ from [Conn.Err].
type Result struct {
	Done, Released       bool
	Written, WireWritten int
	Err                  error
}

// Ticket tracks an accepted send. Copies refer to the same command.
// Return a completed ticket once, using any copy.
type Ticket struct {
	conn               *Conn
	parent, generation uint64
	slot               int
}

func (t Ticket) lookup() *sendSlot {
	if t.conn == nil || t.parent != t.conn.generation {
		return nil
	}
	x := &t.conn.commands[t.slot]
	if !x.used || x.generation != t.generation {
		return nil
	}
	return x
}

// Observe returns a snapshot of the send, including after the connection
// closes. Once any copy calls [Ticket.Return] successfully, all copies are stale
// and Observe returns false.
func (t Ticket) Observe() (Result, bool) {
	x := t.lookup()
	if x == nil {
		return Result{}, false
	}
	return Result{x.done, true, max(0, x.written-x.header), x.written, x.err}, true
}

// Return releases the command slot. It returns [iox.ErrWouldBlock] while the
// write is pending and [ErrStale] for an invalid or already returned ticket.
func (t Ticket) Return() error {
	x := t.lookup()
	if x == nil {
		return ErrStale
	}
	if !x.done {
		return iox.ErrWouldBlock
	}
	x.used = false
	x.data = x.data[:0]
	x.err = nil
	t.conn.returned++
	t.conn.freeFrom = min(t.conn.freeFrom, uint16(t.slot))
	t.conn.wake()
	return nil
}
func (c *Conn) complete(i int, err error) {
	x := &c.commands[i]
	if x.done {
		return
	}
	x.done, x.err = true, err
	if c.opts.OnComplete != nil {
		c.opts.OnComplete(Ticket{c, c.generation, x.generation, i})
	}
}
