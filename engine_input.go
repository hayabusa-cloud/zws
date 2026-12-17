// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"encoding/binary"

	"code.hybscloud.com/iox"
)

type inputState struct {
	header              [14]byte
	headerN, headerSize int
	length, left        uint64
	key                 [4]byte
	opcode              uint8
	fin, masked, parsed bool
	control             [125]byte
	controlN            int
}

// Input consumes a prefix of read-only transport bytes. quantum bounds parser
// steps, each at most ChunkBytes payload bytes. ErrMore means a caller-owned
// suffix remains; ErrWouldBlock means more input is needed. Always retain p[n:].
// An Abort from a callback stops consumption and returns its terminal error.
func (c *Conn) Input(p []byte, quantum int) (n int, err error) {
	if c.phase == WsPhaseClosed || c.inputEnded {
		return 0, ErrClosed
	}
	if quantum < 1 {
		return 0, iox.ErrMore
	}
	for steps := 0; steps < quantum && n < len(p); steps++ {
		x := &c.input
		if !x.parsed {
			if x.headerSize == 0 {
				x.headerSize = 2
			}
			k := copy(x.header[x.headerN:x.headerSize], p[n:])
			x.headerN += k
			n += k
			if x.headerN < x.headerSize {
				break
			}
			if x.headerSize == 2 {
				switch x.header[1] & 127 {
				case 126:
					x.headerSize += 2
				case 127:
					x.headerSize += 8
				}
				if x.header[1]&128 != 0 {
					x.headerSize += 4
				}
				if x.headerSize > 2 {
					continue
				}
			}
			if err = c.parseHeader(); err != nil {
				c.Abort(err)
				return n, err
			}
			if x.left == 0 {
				if err = c.finishFrame(); err != nil {
					c.Abort(err)
					return n, err
				}
			}
			if c.phase == WsPhaseClosed {
				return n, c.err
			}
			continue
		}
		k := min(len(p)-n, len(c.scratch))
		if uint64(k) > x.left {
			k = int(x.left)
		}
		data := p[n : n+k]
		if x.masked {
			maskBytes(c.scratch, data, x.key, x.length-x.left)
			data = c.scratch[:k]
		}
		x.left -= uint64(k)
		n += k
		if x.opcode >= 8 {
			copy(x.control[x.controlN:], data)
			x.controlN += k
		} else {
			end := x.left == 0 && x.fin
			if c.messageOpcode == OpText && (!c.utf.feed(data) || end && c.utf.left != 0) {
				c.Abort(ErrProtocolViolation)
				return n, ErrProtocolViolation
			}
			if err = c.deliver(data, end); err != nil {
				c.Abort(err)
				return n, err
			}
		}
		if c.phase == WsPhaseClosed {
			return n, c.err
		}
		if x.left == 0 {
			if err = c.finishFrame(); err != nil {
				c.Abort(err)
				return n, err
			}
		}
	}
	if n < len(p) {
		return n, iox.ErrMore
	}
	if c.input.headerN != 0 {
		return n, iox.ErrWouldBlock
	}
	return n, nil
}

// InputPair reads first followed by second as one read-only input to [Conn.Input].
// The two slices share a step budget. Their boundary does not split a header,
// a callback chunk or a guard check. The returned count spans both slices.
// For example, a circular buffer can advance its head by n after one call.
func (c *Conn) InputPair(first, second []byte, quantum int) (n int, err error) {
	if len(second) == 0 || quantum < 1 || c.phase == WsPhaseClosed || c.inputEnded {
		return c.Input(first, quantum)
	}
	// While the cut is ahead, give Input one whole parser step at a time.
	// At most one step straddles the cut. Its header or payload already
	// has space on the connection, even when ChunkBytes is one.
	for n < len(first) {
		p := first[n:]
		x := &c.input
		if !x.parsed {
			end := max(2, x.headerSize)
			if len(p) < end-x.headerN {
				p = joinInput(x.header[x.headerN:end], p, second)
			}
		} else if len(p) < len(c.scratch) && uint64(len(p)) < x.left {
			size := min(uint64(len(c.scratch)), x.left)
			p = joinInput(c.scratch[:size], p, second)
		}
		k, err := c.Input(p, 1)
		n += k
		// A terminal callback or the last byte fixes the result. Otherwise
		// only the joined input can determine whether a suffix remains.
		if c.phase == WsPhaseClosed || n == len(first)+len(second) {
			return n, err
		}
		quantum--
		if quantum == 0 {
			return n, iox.ErrMore
		}
	}
	k, err := c.Input(second[n-len(first):], quantum)
	return n + k, err
}

func joinInput(dst, first, second []byte) []byte {
	n := copy(dst, first)
	return dst[:n+copy(dst[n:], second)]
}

func (c *Conn) parseHeader() error {
	x := &c.input
	h := x.header[:]
	if h[0]&0x70 != 0 {
		return ErrReservedBits
	}
	x.fin, x.opcode, x.masked = h[0]&128 != 0, h[0]&15, h[1]&128 != 0
	if !validOpcode(x.opcode) || x.masked != (c.role == ServerRole) {
		return ErrProtocolViolation
	}
	// A peer waiting for our Close may still have a Ping or Pong in flight.
	if c.closeReceived && x.opcode != OpPing && x.opcode != OpPong {
		return ErrProtocolViolation
	}
	x.length = uint64(h[1] & 127)
	pos := 2
	switch x.length {
	case 126:
		x.length = uint64(binary.BigEndian.Uint16(h[2:4]))
		pos = 4
		if x.length < 126 {
			return ErrProtocolViolation
		}
	case 127:
		x.length = binary.BigEndian.Uint64(h[2:10])
		pos = 10
		if x.length <= 65535 || x.length>>63 != 0 {
			return ErrProtocolViolation
		}
	}
	if x.opcode >= 8 {
		if !x.fin || x.length > 125 {
			return ErrPayloadLimit
		}
	} else {
		if x.opcode == OpContinuation {
			if !c.messageOpen {
				return ErrProtocolViolation
			}
		} else {
			if c.messageOpen {
				return ErrProtocolViolation
			}
			c.messageOpen, c.messageBegin, c.messageOpcode = true, true, x.opcode
			c.messageBytes = 0
			c.utf = utf8State{}
			c.assembly = c.assembly[:0]
		}
		if x.length > uint64(c.opts.MaxMessage)-c.messageBytes {
			return ErrMessageTooLong
		}
		c.messageBytes += x.length
		if c.opts.AssemblyBytes > 0 && c.messageBytes > uint64(cap(c.assembly)) {
			return ErrBufferFull
		}
	}
	if x.masked {
		copy(x.key[:], h[pos:pos+4])
	}
	x.left, x.parsed = x.length, true
	return nil
}

func (c *Conn) deliver(data []byte, end bool) error {
	chunk := Chunk{c.messageOpcode, data[:len(data):len(data)], c.messageBegin, end}
	if err := c.check(true, chunk); err != nil {
		return err
	}
	if c.opts.AssemblyBytes > 0 {
		n := len(c.assembly)
		c.assembly = c.assembly[:n+len(data)]
		copy(c.assembly[n:], data)
		if end && c.opts.OnMessage != nil {
			c.opts.OnMessage(c, Message{c.messageOpcode, c.assembly[:len(c.assembly):len(c.assembly)]})
		}
	} else if c.opts.OnChunk != nil {
		c.opts.OnChunk(c, chunk)
	}
	c.messageBegin = false
	return nil
}

func (c *Conn) finishFrame() error {
	x := &c.input
	if x.opcode < 8 {
		if x.length == 0 {
			if x.fin && c.messageOpcode == OpText && c.utf.left != 0 {
				return ErrProtocolViolation
			}
			if err := c.deliver(nil, x.fin); err != nil {
				return err
			}
		}
		if x.fin {
			c.messageOpen = false
		}
	} else {
		p := x.control[:x.controlN:x.controlN]
		switch x.opcode {
		case OpPing:
			if !c.closeReceived {
				c.pongN = copy(c.pong[:], p)
				c.pongPending = true
				c.wake()
			}
		case OpPong:
			if c.opts.OnPong != nil {
				c.opts.OnPong(c, p)
			}
		case OpClose:
			cp, err := ParseClosePayload(p)
			if err != nil {
				return err
			}
			c.closeReceived, c.pongPending = true, false
			reply := !c.closeRequested
			if reply {
				c.queueClose(p)
			}
			if c.opts.OnPeerClose != nil {
				code := cp.Code
				if len(p) == 0 {
					code = CloseNoStatus
				}
				c.opts.OnPeerClose(c, code, cp.Reason)
			}
			// OnPeerClose may have aborted the connection.
			if reply && c.phase == WsPhaseClosing {
				c.settleClose(true)
			} else if c.phase == WsPhaseClosing && c.closeSent && !c.out.live {
				// The peer's Close made an EOF-only output available.
				c.wake()
			}
		}
	}
	*x = inputState{}
	c.maybeClosed()
	return c.err
}

// utf8State validates Unicode scalar values, including shortest encoding and
// surrogate/range restrictions, without buffering an entire text message.
type utf8State struct {
	left      uint8
	low, high byte
}

func (s *utf8State) feed(p []byte) bool {
	for _, b := range p {
		if s.left != 0 {
			if b < s.low || b > s.high {
				return false
			}
			s.left--
			s.low, s.high = 0x80, 0xbf
			continue
		}
		s.low, s.high = 0x80, 0xbf
		switch {
		case b < 0x80:
		case b >= 0xc2 && b <= 0xdf:
			s.left = 1
		case b >= 0xe0 && b <= 0xef:
			s.left = 2
			if b == 0xe0 {
				s.low = 0xa0
			}
			if b == 0xed {
				s.high = 0x9f
			}
		case b >= 0xf0 && b <= 0xf4:
			s.left = 3
			if b == 0xf0 {
				s.low = 0x90
			}
			if b == 0xf4 {
				s.high = 0x8f
			}
		default:
			return false
		}
	}
	return true
}
