// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"encoding/binary"
	"math"

	"code.hybscloud.com/iox"
)

// Frame represents a parsed WebSocket frame.
type Frame struct {
	Fin     bool
	Opcode  uint8
	Masked  bool
	Payload []byte
	MaskKey [4]byte
}

// IsControl returns true for control frames (close, ping, pong).
func (f *Frame) IsControl() bool {
	return f.Opcode >= 0x8
}

func validOpcode(opcode uint8) bool {
	switch opcode {
	case OpContinuation, OpText, OpBinary, OpClose, OpPing, OpPong:
		return true
	default:
		return false
	}
}

// ParseFrame parses a WebSocket frame from buf.
// Returns the frame and the total number of bytes consumed.
// If the buffer is incomplete, returns (Frame{}, 0, [iox.ErrWouldBlock]).
// The payload aliases buf and its capacity equals its length. Parsing a masked
// frame unmasks the payload in place and requires exclusive access to those bytes.
// Use [Conn.Input] for read-only incremental input.
func ParseFrame(buf []byte) (Frame, int, error) {
	if len(buf) < 2 {
		return Frame{}, 0, iox.ErrWouldBlock
	}

	b0, b1 := buf[0], buf[1]
	fin := b0&0x80 != 0
	rsv := b0 & 0x70
	if rsv != 0 {
		return Frame{}, 0, ErrReservedBits
	}
	opcode := b0 & 0x0F
	if !validOpcode(opcode) {
		return Frame{}, 0, ErrProtocolViolation
	}
	masked := b1&0x80 != 0
	payloadLen := uint64(b1 & 0x7F)

	pos := 2

	switch {
	case payloadLen == 126:
		if len(buf) < pos+2 {
			return Frame{}, 0, iox.ErrWouldBlock
		}
		payloadLen = uint64(binary.BigEndian.Uint16(buf[pos:]))
		if payloadLen < 126 {
			return Frame{}, 0, ErrProtocolViolation
		}
		pos += 2
	case payloadLen == 127:
		if len(buf) < pos+8 {
			return Frame{}, 0, iox.ErrWouldBlock
		}
		payloadLen = binary.BigEndian.Uint64(buf[pos:])
		// RFC 6455 §5.2: the most significant bit MUST be 0.
		if payloadLen>>63 != 0 {
			return Frame{}, 0, ErrPayloadLimit
		}
		if payloadLen <= 65535 {
			return Frame{}, 0, ErrProtocolViolation
		}
		pos += 8
	}

	// RFC 6455 §5.5: control frames must have payload ≤ 125 and FIN set.
	if opcode >= 0x8 && (payloadLen > 125 || !fin) {
		return Frame{}, 0, ErrPayloadLimit
	}

	var maskKey [4]byte
	if masked {
		if len(buf) < pos+4 {
			return Frame{}, 0, iox.ErrWouldBlock
		}
		copy(maskKey[:], buf[pos:pos+4])
		pos += 4
	}

	if payloadLen > uint64(len(buf)-pos) {
		return Frame{}, 0, iox.ErrWouldBlock
	}
	end := pos + int(payloadLen)

	// Zero-copy: payload is a slice into the input buffer.
	// For masked frames, unmask in-place.
	payload := buf[pos:end:end]
	if masked {
		MaskPayload(payload, maskKey)
	}

	return Frame{
		Fin:     fin,
		Opcode:  opcode,
		Masked:  masked,
		Payload: payload,
		MaskKey: maskKey,
	}, end, nil
}

// EncodeFrame writes a WebSocket frame to dst and returns the number of bytes
// written. The payload may overlap dst. If the full frame does not fit,
// EncodeFrame returns zero without writing. Use [FrameSize] to size dst.
func EncodeFrame(dst []byte, fin bool, opcode uint8, mask bool, maskKey [4]byte, payload []byte) int {
	plen := len(payload)
	total := FrameSize(plen, mask)
	if total < 0 || total > len(dst) {
		return 0
	}
	headerLen := total - plen
	wirePayload := dst[headerLen:total]
	copy(wirePayload, payload)

	dst[0] = opcode & 0x0f
	if fin {
		dst[0] |= 0x80
	}
	switch {
	case plen <= 125:
		dst[1] = byte(plen)
	case plen <= 65535:
		dst[1] = 126
		binary.BigEndian.PutUint16(dst[2:], uint16(plen))
	default:
		dst[1] = 127
		binary.BigEndian.PutUint64(dst[2:], uint64(plen))
	}
	if mask {
		dst[1] |= 0x80
		copy(dst[headerLen-4:headerLen], maskKey[:])
		MaskPayload(wirePayload, maskKey)
	}
	return total
}

// FrameSize returns the encoded frame size, including the mask key when
// masked. It returns -1 for a negative payload length or a total larger than
// the largest int.
func FrameSize(payloadLen int, masked bool) int {
	headerLen := 2
	switch {
	case payloadLen > 65535:
		headerLen += 8
	case payloadLen > 125:
		headerLen += 2
	}
	if masked {
		headerLen += 4
	}
	if payloadLen < 0 || payloadLen > math.MaxInt-headerLen {
		return -1
	}
	return headerLen + payloadLen
}
