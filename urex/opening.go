// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex

import (
	"errors"
	"slices"
	"strings"
	"time"
	"unsafe"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/internal/offer"
)

var ErrOpening = errors.New("zws/urex: WebSocket opening rejected")

// Open queues a client Extended CONNECT request and returns its pending HTTP/2
// stream. OnOpen delivers the WebSocket session after a successful response passes validation.
// Supply :method CONNECT, :protocol websocket, :scheme http or https, and
// sec-websocket-version 13. The binding stores up to 1,024 bytes of
// sec-websocket-protocol values, including one comma between fields.
// A larger offer returns [ErrOpening] even when all session slots are busy.
// No extension offer is supported. The core Mask provider is required.
// A mounted binding accepts only a core borrowed from its own parent.
// For work deferred past the borrowing callback, use [Binding.OpenEndpoint].
// For a valid request, a draining parent returns [zh2.ErrDraining] even
// when all sessions are in use. On a live parent, a stopped WebSocket
// binding returns [zws.ErrClosed].
//
// Only a nil error queues CONNECT. On [iox.ErrWouldBlock], keep the request
// and retry after a relevant change. If the HTTP/2 request guard returns
// [iox.ErrMore], follow its retry policy. Neither refusal starts OpenTimeout
// or triggers OnOpenError. Core.Wake signals session capacity. The parent
// and policy owners signal their own changes.
func (b *Binding) Open(c *zh2.Conn, headers []zh2.Header) (zh2.StreamRef, error) {
	var e urex.Endpoint
	if b.parent != nil {
		var ok bool
		if e, ok = b.parent.Endpoint(c); !ok {
			return zh2.StreamRef{}, zws.ErrStale
		}
	}
	return b.open(c, e, headers)
}

// OpenEndpoint queues an opening on the exact native client endpoint captured
// at HTTP/2 readiness. It returns [zws.ErrTransition] before mounting and
// [zws.ErrStale] if the parent has no current attachment for e.
// It follows [Binding.Open]'s admission and retry rules. On success
// [Options.OnOpen] delivers the session after the peer accepts.
func (b *Binding) OpenEndpoint(e urex.Endpoint, headers []zh2.Header) (zh2.StreamRef, error) {
	if b.parent == nil {
		return zh2.StreamRef{}, zws.ErrTransition
	}
	c, ok := b.parent.Connection(e)
	if !ok {
		return zh2.StreamRef{}, zws.ErrStale
	}
	return b.open(c, e, headers)
}

func (b *Binding) open(c *zh2.Conn, e urex.Endpoint, headers []zh2.Header) (zh2.StreamRef, error) {
	if !b.wrapped || c.Role() != zh2.ClientRole || b.opts.Core.Mask == nil {
		return zh2.StreamRef{}, zws.ErrOptions
	}
	if !b.openingRequest(headers, zws.ClientRole) {
		return zh2.StreamRef{}, ErrOpening
	}
	if c.Closed() {
		return zh2.StreamRef{}, zh2.ErrClosed
	}
	if c.Draining() {
		return zh2.StreamRef{}, zh2.ErrDraining
	}
	if b.stopping {
		return zh2.StreamRef{}, zws.ErrClosed
	}
	s, err := b.allocate(zws.ClientRole)
	if err != nil {
		return zh2.StreamRef{}, err
	}
	s.saveProtocols(headers)
	r, t, err := c.Request(headers, false)
	if err != nil {
		s.discardOpening(err)
		b.occupied.remove(int(s.slot))
		return zh2.StreamRef{}, err
	}
	s.stream, s.opening, s.endpoint = r, t, e
	b.streams.add(r, int(s.slot))
	b.tickets.add(t, s.openingLink())
	b.armOpening(s)
	b.Wake()
	return r, nil
}

func (b *Binding) headers(r zh2.StreamRef, hs []zh2.Header, end bool) {
	if s := b.find(r); s != nil {
		// After Stop the driver settles pending openings, even if the
		// parent has a response ready before the first cleanup step.
		if b.stopping || s.revoked || s.core.Phase() == zws.WsPhaseClosed {
			return
		}
		if s.phase != clientOpening {
			b.fail(s, ErrOpening)
			return
		}
		status := value(hs, ":status")
		if len(status) == 3 && status[0] == '1' && !end {
			return
		}
		selected := value(hs, "sec-websocket-protocol")
		selections := count(hs, "sec-websocket-protocol")
		if end || len(status) != 3 || status[0] != '2' || !r.Tunnel() ||
			count(hs, "sec-websocket-extensions") != 0 || count(hs, "sec-websocket-accept") != 0 ||
			selections > 1 || selections == 1 && (!offer.Token(selected) || !hasProtocol(protocolString(s.protocol), selected)) {
			b.fail(s, ErrOpening)
			return
		}
		s.setSubprotocol(selected)
		b.publish(s)
		return
	}
	if r.Connection().Role() != zh2.ServerRole || value(hs, ":protocol") != "websocket" {
		if b.hooks.OnHeaders != nil {
			b.hooks.OnHeaders(r, hs, end)
		}
		return
	}
	// The parent can outlive the WebSocket driver. Refuse a late CONNECT
	// without reserving a response ticket that nobody can collect.
	if b.stopping {
		b.reject(r, zws.ErrClosed)
		return
	}
	if end || b.opts.Accept == nil || !b.openingRequest(hs, zws.ServerRole) {
		b.reject(r, ErrOpening)
		return
	}
	selected, err := b.opts.Accept(r, hs)
	if err != nil || len(selected) > protocolBytes ||
		selected != "" && (!offer.Token(selected) || !offered(hs, selected)) {
		b.reject(r, ErrOpening)
		return
	}
	s, err := b.allocate(zws.ServerRole)
	if err != nil {
		b.reject(r, err)
		return
	}
	s.stream = r
	b.streams.add(r, int(s.slot))
	if b.parent != nil {
		s.endpoint, _ = b.parent.Endpoint(r.Connection())
	}
	s.setSubprotocol(selected)
	s.response[0] = zh2.Header{Name: ":status", Value: "200"}
	// Keep the selected name stable through response admission and return.
	s.response[1] = zh2.Header{Name: "sec-websocket-protocol", Value: protocolString(s.protocol)}
	b.respond(s)
	b.Wake()
}

// The validated client selection fits in the stored offer. The server checks
// its capacity before admitting the response.
func (s *session) setSubprotocol(selected string) {
	s.protocol = s.protocol[:len(selected)]
	copy(s.protocol, selected)
}

func (b *Binding) respond(s *session) {
	n := 1
	if len(s.protocol) != 0 {
		n = 2
	}
	t, err := s.stream.SendHeaders(s.response[:n], false)
	if err != nil {
		if failed(err) {
			b.fail(s, err)
		} else {
			b.armOpening(s)
		}
		return
	}
	s.opening = t
	b.tickets.add(t, s.openingLink())
	// A retry uses this visit's command. Mark it before OnOpen can queue
	// work for the next turn. Outside manual Step the cursor is zero.
	s.visited = s.slot < b.collected
	b.publish(s)
}

// Manual owners supply the clock in Step. A callback can admit a client
// after slot collection. Remember only the prefix searched by allocate.
func (b *Binding) armOpening(s *session) {
	if b.parent == nil {
		if s.phase == clientOpening {
			b.opened = max(b.opened, s.slot+1)
		}
	} else if s.deadline.IsZero() {
		s.deadline = time.Now().Add(b.opts.OpenTimeout)
	}
}

func (b *Binding) publish(s *session) {
	// Client headers can precede driver service. A server retry can cross
	// the deadline during admission. Keep either ticket until collection.
	if b.parent != nil && !s.deadline.IsZero() && !time.Now().Before(s.deadline) {
		b.fail(s, zws.ErrDeadline)
		return
	}
	s.phase = published
	s.deadline = time.Time{}
	if b.opts.OnOpen != nil {
		b.opts.OnOpen(Session{b, s.generation, int(s.slot)})
	}
}

func (b *Binding) reject(r zh2.StreamRef, err error) {
	// Reset calls the wrapped OnReset synchronously.
	b.rejecting = r
	_ = r.Reset(zh2.ErrCodeCancel)
	b.rejecting = zh2.StreamRef{}
	if b.opts.OnOpenError != nil {
		b.opts.OnOpenError(r, err)
	}
}

func value(hs []zh2.Header, name string) string {
	for _, h := range hs {
		if h.Name == name {
			return h.Value
		}
	}
	return ""
}

func count(hs []zh2.Header, name string) (n int) {
	for _, h := range hs {
		if h.Name == name {
			n++
		}
	}
	return
}

func (b *Binding) openingRequest(hs []zh2.Header, role zws.Role) bool {
	if value(hs, ":method") != "CONNECT" || value(hs, ":protocol") != "websocket" ||
		count(hs, "sec-websocket-version") != 1 || value(hs, "sec-websocket-version") != "13" ||
		count(hs, "sec-websocket-key") != 0 || count(hs, "sec-websocket-accept") != 0 {
		return false
	}
	scheme := value(hs, ":scheme")
	if !(len(scheme) == 4 && strings.EqualFold(scheme, "http") || len(scheme) == 5 && strings.EqualFold(scheme, "https")) {
		return false
	}
	present := false
	remaining := protocolBytes
	names := b.protocols
	n := 0
	defer func() { clear(names[:n]) }()
	var extensions offer.Extensions
	for _, h := range hs {
		if h.Name == "sec-websocket-extensions" && (role == zws.ClientRole || !extensions.Add(h.Value)) {
			return false
		}
		if h.Name != "sec-websocket-protocol" {
			continue
		}
		if role == zws.ClientRole {
			if present {
				remaining-- // comma between fields
			}
			if len(h.Value) > remaining {
				return false
			}
			remaining -= len(h.Value)
		}
		present = true
		for part := range strings.SplitSeq(h.Value, ",") {
			v := strings.Trim(part, " \t")
			// RFC 9110 section 5.6.1 allows empty list elements on receipt only.
			if v == "" && role == zws.ServerRole {
				continue
			}
			if !offer.Token(v) || n == len(names) {
				return false
			}
			names[n] = v
			n++
		}
	}
	if !extensions.Complete() || present && n == 0 {
		return false
	}
	if n < 2 {
		return true
	}
	// Sort only the borrowed views. Accept sees the original preference order.
	slices.Sort(names[:n])
	for i := 1; i < n; i++ {
		if names[i] == names[i-1] {
			return false
		}
	}
	return true
}

func offered(hs []zh2.Header, s string) bool {
	for _, h := range hs {
		if h.Name == "sec-websocket-protocol" && hasProtocol(h.Value, s) {
			return true
		}
	}
	return false
}

func hasProtocol(list, s string) bool {
	for v := range strings.SplitSeq(list, ",") {
		if strings.Trim(v, " \t") == s {
			return true
		}
	}
	return false
}

// openingRequest checked the combined length before claiming the session.
func (s *session) saveProtocols(hs []zh2.Header) {
	dst := s.protocol[:cap(s.protocol)]
	n := 0
	for _, h := range hs {
		if h.Name != "sec-websocket-protocol" {
			continue
		}
		if n != 0 {
			dst[n] = ','
			n++
		}
		n += copy(dst[n:], h.Value)
	}
	s.protocol = dst[:n]
}

// The session owns this immutable field storage until opening retirement.
func protocolString(p []byte) string { return unsafe.String(unsafe.SliceData(p), len(p)) }
