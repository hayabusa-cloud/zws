// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package offer checks WebSocket field syntax for both native openings.
package offer

import "strings"

type field interface{ ~string | ~[]byte }

// Token recognizes a nonempty HTTP token.
func Token[T field](s T) bool { return len(s) != 0 && tokenLen(s) == len(s) }

func tokenByte(b byte) bool {
	return b > 32 && b < 127 && strings.IndexByte("()<>@,;:\\\"/[]?={}", b) < 0
}

func tokenLen[T field](s T) int {
	for i := range len(s) {
		if !tokenByte(s[i]) {
			return i
		}
	}
	return len(s)
}

func trim[T field](s T) T {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	return s
}

// Extensions validates a repeated Sec-WebSocket-Extensions list. The zero
// value describes an absent field. Neither adapter selects extensions.
type Extensions struct{ present, found bool }

// Add scans a field without retaining its bytes. A false result rejects
// the opening immediately. Ignore empty elements on receipt (RFC 9110 §5.6.1).
func (e *Extensions) Add[T field](s T) bool {
	e.present = true
	for s = trim(s); len(s) > 0; s = trim(s[1:]) {
		if s[0] == ',' {
			continue
		}
		n := tokenLen(s)
		if n == 0 {
			return false
		}
		e.found = true
		s = trim(s[n:])
		for len(s) > 0 && s[0] == ';' {
			s = trim(s[1:])
			n = tokenLen(s)
			if n == 0 {
				return false
			}
			s = trim(s[n:])
			if len(s) > 0 && s[0] == '=' {
				s = trim(s[1:])
				n = valueLen(s)
				if n == 0 {
					return false
				}
				s = trim(s[n:])
			}
		}
		if len(s) == 0 {
			break
		}
		if s[0] != ',' {
			return false
		}
	}
	return true
}

// Complete checks the minimum element count after all fields passed Add.
func (e Extensions) Complete() bool { return !e.present || e.found }

// RFC 6455 section 9.1 requires a quoted value to unescape to one token.
func valueLen[T field](s T) int {
	if len(s) == 0 || s[0] != '"' {
		return tokenLen(s)
	}
	for i := 1; i < len(s); i++ {
		if s[i] == '"' {
			if i == 1 {
				return 0
			}
			return i + 1
		}
		if s[i] == '\\' {
			i++
			if i == len(s) {
				return 0
			}
		}
		if !tokenByte(s[i]) {
			return 0
		}
	}
	return 0
}
