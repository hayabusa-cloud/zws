// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"encoding/binary"
	"slices"
	"unicode/utf8"
)

// ClosePayload represents a parsed WebSocket close frame payload
// per RFC 6455 §7.1.6.
type ClosePayload struct {
	Code   uint16
	Reason []byte
}

// ParseClosePayload parses a close frame's payload. Empty payloads
// are valid (no status code). A single byte is a protocol error.
// The returned Reason borrows only the reason bytes from payload.
func ParseClosePayload(payload []byte) (ClosePayload, error) {
	if len(payload) == 0 {
		return ClosePayload{}, nil
	}
	if len(payload) > 125 {
		return ClosePayload{}, ErrPayloadLimit
	}
	if len(payload) == 1 {
		return ClosePayload{}, ErrProtocolViolation
	}
	code := binary.BigEndian.Uint16(payload[:2])
	if !isValidCloseCode(code) {
		return ClosePayload{}, ErrProtocolViolation
	}
	reason := payload[2:len(payload):len(payload)]
	if !utf8.Valid(reason) {
		return ClosePayload{}, ErrProtocolViolation
	}
	return ClosePayload{
		Code:   code,
		Reason: reason,
	}, nil
}

// EncodeClosePayload validates and encodes a close status code and optional
// reason phrase into a close frame payload. It appends to dst and permits
// the reason to share its backing array. Provide room for up to 125 additional
// bytes to avoid allocation. On error, it returns dst unchanged.
func EncodeClosePayload(dst []byte, code uint16, reason []byte) ([]byte, error) {
	if code == CloseNoStatus {
		if len(reason) != 0 {
			return dst, ErrProtocolViolation
		}
		return dst, nil
	}
	if !isValidCloseCode(code) {
		return dst, ErrProtocolViolation
	}
	if len(reason) > 123 {
		return dst, ErrPayloadLimit
	}
	if !utf8.Valid(reason) {
		return dst, ErrProtocolViolation
	}
	start := len(dst)
	size := 2 + len(reason)
	dst = slices.Grow(dst, size)[:start+size]
	copy(dst[start+2:], reason)
	binary.BigEndian.PutUint16(dst[start:], code)
	return dst, nil
}

// isValidCloseCode checks whether a close status code is valid per
// RFC 6455 §7.4.1 and the current IANA WebSocket Close Code registry.
func isValidCloseCode(code uint16) bool {
	switch {
	case code < 1000:
		return false
	case code >= 1000 && code <= 1003:
		return true
	case code == 1004:
		return false // reserved
	case code == 1005:
		return false // MUST NOT be set in a close frame
	case code == 1006:
		return false // MUST NOT be set in a close frame
	case code >= 1007 && code <= 1014:
		return true
	case code == 1015:
		return false // MUST NOT be set in a close frame
	case code >= 3000 && code <= 3999:
		return true // registered
	case code >= 4000 && code <= 4999:
		return true // private use
	default:
		return false
	}
}

// WsPhase tracks the WebSocket connection lifecycle.
type WsPhase uint8

const (
	WsPhaseOpen    WsPhase = iota
	WsPhaseClosing         // close requested or received; obligations remain
	WsPhaseClosed          // logical termination; inspect Conn.Err and Retired
)
