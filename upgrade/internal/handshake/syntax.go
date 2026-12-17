// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package handshake

import (
	"bytes"
	"net/netip"
	"unsafe"
)

func equal(p []byte, s string) bool { return bytes.EqualFold(p, []byte(s)) }
func alnum(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9'
}

func fieldValue(p []byte) bool {
	for _, b := range p {
		if b < 0x20 && b != '\t' || b == 0x7f {
			return false
		}
	}
	return true
}

// Accept origin form only. Preserve escapes for the application router.
func validTarget(p []byte) bool {
	if len(p) == 0 || p[0] != '/' {
		return false
	}
	for i := 0; i < len(p); i++ {
		if p[i] == '%' {
			if i+2 >= len(p) || !hexDigit(p[i+1]) || !hexDigit(p[i+2]) {
				return false
			}
			i += 2
		} else if !alnum(p[i]) && bytes.IndexByte([]byte("-._~!$&'()*+,;=:@/?"), p[i]) < 0 {
			return false
		}
	}
	return true
}

func hexDigit(b byte) bool {
	return b >= '0' && b <= '9' || b >= 'A' && b <= 'F' || b >= 'a' && b <= 'f'
}

// Limit the browser profile to ASCII host names, IPv4 and bracketed IPv6.
func validHost(p []byte) bool {
	if len(p) == 0 {
		return false
	}
	if p[0] == '[' {
		literal, rest, ok := bytes.Cut(p[1:], []byte("]"))
		if !ok || len(literal) > 45 || bytes.IndexByte(literal, '%') >= 0 {
			return false
		}
		// The header is immutable for this call. No zone is allowed and
		// neither the parsed address nor the error escapes this borrow.
		addr, err := netip.ParseAddr(unsafe.String(unsafe.SliceData(literal), len(literal)))
		return err == nil && addr.Is6() && (len(rest) == 0 || rest[0] == ':' && port(rest[1:]))
	}
	host, number, specified := bytes.Cut(p, []byte(":"))
	if len(host) == 0 || specified && !port(number) {
		return false
	}
	for _, b := range host {
		if !alnum(b) && b != '-' && b != '.' && b != '_' {
			return false
		}
	}
	return true
}

func port(p []byte) bool {
	n := 0
	for _, b := range p {
		if b < '0' || b > '9' {
			return false
		}
		n = n*10 + int(b-'0')
		if n > 65535 {
			return false
		}
	}
	return len(p) > 0
}
