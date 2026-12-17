// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"errors"
	"slices"
	"unicode/utf8"
)

// Message reassembly errors.
var (
	ErrMessageTooLong = errors.New("zws: message exceeds size limit")
)

// Message represents a complete WebSocket message. Payload is a borrowed view
// into receive or reassembly storage, with capacity equal to the message length.
// OnMessage and HandleMessage callbacks must treat it as read-only and copy any
// bytes they retain after returning.
type Message struct {
	Opcode  uint8
	Payload []byte
}

// reassemblyState tracks the message reassembly state machine.
type reassemblyState uint8

const (
	reassemblyIdle reassemblyState = iota
	reassemblyAccumulating
)

// MsgReassembly accumulates fragmented WebSocket frames into complete
// messages. Single-frame messages take the zero-copy fast path.
type MsgReassembly struct {
	buf     []byte
	opcode  uint8
	state   reassemblyState
	maxSize int
}

// NewMsgReassembly creates a message reassembly with the given maximum
// message size in bytes.
func NewMsgReassembly(maxSize int) *MsgReassembly {
	bufCap := maxSize
	if bufCap < 0 {
		bufCap = 0
	}
	return NewMsgReassemblyBuffer(maxSize, bufCap)
}

// NewMsgReassemblyBuffer creates message reassembly with an owned
// accumulation buffer for fragmented messages.
func NewMsgReassemblyBuffer(maxSize int, bufCap int) *MsgReassembly {
	if bufCap < 0 {
		bufCap = 0
	}
	return &MsgReassembly{
		buf:     make([]byte, 0, bufCap),
		maxSize: maxSize,
	}
}

// Feed processes a single frame and returns a completed message or an
// error. If the frame is part of a fragmented message that is not yet
// complete, it returns (Message{}, false, nil) — the caller should continue
// feeding frames. Control frames should be handled before calling Feed.
func (m *MsgReassembly) Feed(frame Frame) (Message, bool, error) {
	switch m.state {
	case reassemblyIdle:
		if frame.Opcode == OpContinuation {
			return Message{}, false, ErrProtocolViolation
		}
		if frame.Fin {
			// Fast path: single-frame message, zero-copy.
			if m.maxSize > 0 && len(frame.Payload) > m.maxSize {
				return Message{}, false, ErrMessageTooLong
			}
			if frame.Opcode == OpText && !utf8.Valid(frame.Payload) {
				return Message{}, false, ErrProtocolViolation
			}
			return Message{
				Opcode:  frame.Opcode,
				Payload: slices.Clip(frame.Payload),
			}, true, nil
		}
		// Start fragmented message.
		if m.maxSize > 0 && len(frame.Payload) > m.maxSize {
			return Message{}, false, ErrMessageTooLong
		}
		m.opcode = frame.Opcode
		m.buf = m.buf[:0]
		if err := m.appendPayload(frame.Payload); err != nil {
			return Message{}, false, err
		}
		m.state = reassemblyAccumulating
		return Message{}, false, nil

	case reassemblyAccumulating:
		if frame.Opcode != OpContinuation {
			return Message{}, false, ErrProtocolViolation
		}
		newLen := len(m.buf) + len(frame.Payload)
		if m.maxSize > 0 && newLen > m.maxSize {
			m.reset()
			return Message{}, false, ErrMessageTooLong
		}
		if err := m.appendPayload(frame.Payload); err != nil {
			return Message{}, false, err
		}
		if frame.Fin {
			if m.opcode == OpText && !utf8.Valid(m.buf) {
				m.reset()
				return Message{}, false, ErrProtocolViolation
			}
			msg := Message{
				Opcode:  m.opcode,
				Payload: slices.Clip(m.buf),
			}
			m.state = reassemblyIdle
			return msg, true, nil
		}
		return Message{}, false, nil
	}

	return Message{}, false, ErrProtocolViolation
}

func (m *MsgReassembly) appendPayload(payload []byte) error {
	if len(payload) > cap(m.buf)-len(m.buf) {
		m.reset()
		return ErrBufferFull
	}
	m.buf = append(m.buf, payload...)
	return nil
}

func (m *MsgReassembly) reset() {
	m.buf = m.buf[:0]
	m.state = reassemblyIdle
}

// Reset clears the reassembly state.
func (m *MsgReassembly) Reset() {
	m.reset()
}
