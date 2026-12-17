// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package handshake implements the bounded HTTP/1.1 opening of one server
// WebSocket. The endpoint owner supplies the authorization decision and clock.
package handshake

import (
	"bytes"
	"crypto/sha1"
	"encoding/base64"

	"code.hybscloud.com/zws/internal/offer"
)

// Status describes a request prefix or the reply to send.
type Status uint8

const (
	Incomplete Status = iota
	Valid
	BadRequest
	Forbidden
	Version
	TooLarge
)

const maxProtocol = 1024

// Opening keeps request and response storage for one reusable slot.
type Opening struct {
	header   []byte
	reply    [maxProtocol + 256]byte
	offers   [64][]byte
	key      []byte
	Request  Request
	Protocol []byte
}

// New provisions the request buffer.
func New(limit int) Opening { return Opening{header: make([]byte, 0, limit)} }

// Reset invalidates all views into the previous opening.
func (o *Opening) Reset() {
	o.header = o.header[:0]
	o.key, o.Protocol, o.Request = nil, nil, Request{}
}

// Read consumes through the first blank line, preserving any following bytes.
// Call again only after Incomplete or Reset.
func (o *Opening) Read(p []byte) (int, Status) {
	p = p[:min(len(p), cap(o.header)-len(o.header))]
	for i := 0; i < len(p); {
		line := p[i:]
		if k := bytes.IndexByte(line, '\n'); k >= 0 {
			line = line[:k+1]
		}
		o.header = append(o.header, line...)
		i += len(line)
		n := len(o.header)
		if o.header[n-1] == '\n' {
			if n < 2 || o.header[n-2] != '\r' {
				return i, BadRequest
			}
			if n >= 4 && o.header[n-4] == '\r' && o.header[n-3] == '\n' {
				return i, o.parse(o.header[: n-2 : n-2])
			}
		}
		if n == cap(o.header) {
			return i, TooLarge
		}
	}
	return len(p), Incomplete
}

const switching = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "
const ending = "\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"

// Prepare fixes the reply and the selected name until Reset. A bad selection
// changes the status to BadRequest before any bytes can be admitted.
func (o *Opening) Prepare(status Status, protocol string) ([]byte, Status) {
	p := o.reply[:0]
	if status == Valid && protocol != "" && (len(protocol) > maxProtocol || !o.Request.Offers(protocol)) {
		status = BadRequest
	}
	switch status {
	case Valid:
		// RFC 6455 section 4.2.2 hashes the encoded nonce as received.
		var challenge [60]byte
		copy(challenge[:24], o.key)
		copy(challenge[24:], "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
		digest := sha1.Sum(challenge[:])
		p = append(p, switching...)
		p = base64.StdEncoding.AppendEncode(p, digest[:])
		if protocol != "" {
			p = append(p, "\r\nSec-WebSocket-Protocol: "...)
			start := len(p)
			p = append(p, protocol...)
			o.Protocol = p[start:len(p):len(p)]
		}
		p = append(p, "\r\n\r\n"...)
	case Forbidden:
		p = append(p, "HTTP/1.1 403 Forbidden"+ending...)
	case Version:
		p = append(p, "HTTP/1.1 400 Bad Request\r\nSec-WebSocket-Version: 13"+ending...)
	case TooLarge:
		p = append(p, "HTTP/1.1 431 Request Header Fields Too Large"+ending...)
	default:
		p = append(p, "HTTP/1.1 400 Bad Request"+ending...)
	}
	return p, status
}

// Request borrows a validated origin-form request for the authorization call.
// Target includes the raw query. Origin is nil when absent.
type Request struct {
	Target, Host, Origin []byte
	fields               []byte
	offers               [][]byte
}

// Fields visits every field in wire order, retaining the name's original case.
// Values exclude leading and trailing optional whitespace.
func (r Request) Fields(yield func(name, value []byte) bool) {
	for fields := r.fields; len(fields) > 0; {
		var name, value []byte
		name, value, fields = nextField(fields)
		if !yield(name, value) {
			return
		}
	}
}

// Offers reports an exact, case-sensitive subprotocol offer.
func (r Request) Offers(protocol string) bool {
	for _, name := range r.offers {
		if string(name) == protocol {
			return true
		}
	}
	return false
}

func nextField(fields []byte) (name, value, rest []byte) {
	line, rest, _ := bytes.Cut(fields, []byte("\r\n"))
	name, value, _ = bytes.Cut(line, []byte(":"))
	if value == nil {
		return nil, nil, rest
	}
	value = bytes.Trim(value, " \t")
	return name[:len(name):len(name)], value[:len(value):len(value)], rest
}

func items(value []byte) func(func([]byte) bool) {
	return func(yield func([]byte) bool) {
		for {
			item, rest, more := bytes.Cut(value, []byte(","))
			if !yield(bytes.Trim(item, " \t")) || !more {
				return
			}
			value = rest
		}
	}
}

func (o *Opening) parse(header []byte) Status {
	line, fields, _ := bytes.Cut(header, []byte("\r\n"))
	target, ok := bytes.CutPrefix(line, []byte("GET "))
	if !ok {
		return BadRequest
	}
	target, ok = bytes.CutSuffix(target, []byte(" HTTP/1.1"))
	if !ok || !validTarget(target) {
		return BadRequest
	}

	r := Request{Target: target[:len(target):len(target)], fields: fields, offers: o.offers[:0]}
	var version []byte
	var upgrade, connection, length bool
	var extensions offer.Extensions
	protocolField := false
	for len(fields) > 0 {
		name, value, rest := nextField(fields)
		fields = rest
		if !offer.Token(name) || !fieldValue(value) {
			return BadRequest
		}
		switch {
		case equal(name, "Host"):
			if r.Host != nil || !validHost(value) {
				return BadRequest
			}
			r.Host = value
		case equal(name, "Origin"):
			if r.Origin != nil || len(value) == 0 {
				return BadRequest
			}
			r.Origin = value
		case equal(name, "Upgrade"):
			for v := range items(value) {
				if len(v) == 0 {
					continue
				}
				proto, ver, has := bytes.Cut(v, []byte("/"))
				if !offer.Token(proto) || has && !offer.Token(ver) {
					return BadRequest
				}
				upgrade = upgrade || equal(v, "websocket")
			}
		case equal(name, "Connection"):
			for v := range items(value) {
				if len(v) == 0 {
					continue
				}
				if !offer.Token(v) || equal(v, "close") {
					return BadRequest
				}
				connection = connection || equal(v, "upgrade")
			}
		case equal(name, "Sec-WebSocket-Key"):
			if o.key != nil || !nonce(value) {
				return BadRequest
			}
			o.key = value
		case equal(name, "Sec-WebSocket-Version"):
			if version != nil || len(value) == 0 {
				return BadRequest
			}
			version = value
		case equal(name, "Sec-WebSocket-Protocol"):
			protocolField = true
			for v := range items(value) {
				if len(v) == 0 {
					continue
				}
				if !offer.Token(v) || len(r.offers) == cap(r.offers) {
					return BadRequest
				}
				for _, previous := range r.offers {
					if bytes.Equal(previous, v) {
						return BadRequest
					}
				}
				r.offers = append(r.offers, v)
			}
		case equal(name, "Sec-WebSocket-Extensions"):
			if !extensions.Add(value) {
				return BadRequest
			}
		case equal(name, "Content-Length"):
			if length || string(value) != "0" {
				return BadRequest
			}
			length = true
		case equal(name, "Transfer-Encoding"), equal(name, "Expect"):
			return BadRequest
		}
	}
	if !extensions.Complete() || protocolField && len(r.offers) == 0 || !connection || !upgrade || r.Host == nil || o.key == nil || version == nil {
		return BadRequest
	}
	if string(version) != "13" {
		return Version
	}
	o.Request = r
	return Valid
}

func nonce(p []byte) bool {
	if len(p) != 24 || p[22] != '=' || p[23] != '=' {
		return false
	}
	var buf [18]byte
	n, err := base64.StdEncoding.Strict().Decode(buf[:], p)
	return n == 16 && err == nil
}
