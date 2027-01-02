// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

// Package urex binds zws to RFC 8441 tunnels on an existing zh2/urex owner.
// Wrap the H2 options before constructing that owner, then mount Middleware.
// This package owns no socket, parser, poller, background goroutine or TLS layer.
package urex

import (
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
	"code.hybscloud.com/zws"
)

// Options provisions reusable sessions. Accept authorizes a server opening
// and optionally selects one offered subprotocol. It must check the route,
// Origin and authentication required by the application. A nil Accept rejects
// all requests. Only the selected name must fit in 1,024 bytes. A longer name
// causes the binding to report [ErrOpening] to OnOpenError.
// Accept must not issue commands or reenter either protocol owner. Headers are
// borrowed for its call; a selected protocol must remain valid until copied
// immediately after return. No extension is negotiated. Use the Session
// passed to OnOpen to issue WebSocket commands.
//
// OnOpenError reports a refused or failed opening. A pending opening that
// times out reports [zws.ErrDeadline]. After the binding stops, an incoming
// WebSocket request reports [zws.ErrClosed] without calling Accept.
// The binding resets the stream even when the server has no free session slot.
//
// OpenTimeout and CloseTimeout default to five seconds each.
// A mounted client starts OpenTimeout when HTTP/2 admits the request.
// A mounted server starts the timer when its response first blocks.
// It checks the deadline before each retry and again before calling OnOpen.
// On [iox.ErrWouldBlock] or [iox.ErrMore] from response admission, the
// server keeps the selection and deadline. Call [Binding.Wake] when an
// external guard permits the response, or schedule [Binding.Step] manually.
// A pending opening must finish before the deadline.
// CloseTimeout starts when the driver first sees a closing session without
// a deadline. The first deadline stays in effect. See [Binding.Step] for
// manual service.
//
// Core callbacks follow the [zws.Options] contract. Serialize every operation.
// When an outbound opening finds every session slot occupied, the next slot
// release also calls Core.Wake, if set. Schedule a recheck of all pending
// openings on the owner. A wake reserves no slot.
// WriteBytes is capped by the parent command capacity during Wrap.
type Options struct {
	Sessions, InputBytes, Quantum, WriteBytes int
	OpenTimeout, CloseTimeout                 time.Duration
	Core                                      zws.Options
	Accept                                    func(zh2.StreamRef, []zh2.Header) (string, error)
	OnOpen                                    func(Session)
	OnOpenError                               func(zh2.StreamRef, error)
}

// Binding routes typed H2 streams and drives their bounded WS residuals. Wrap
// and Middleware are cold, one-time assembly operations. Other HTTP streams
// continue to the original H2 callbacks; this binding returns only its tickets.
type Binding struct {
	opts        Options
	hooks       zh2.Options
	sessions    []session
	cores       map[*zws.Conn]uint16 // fixed at construction, independent of publication
	occupied    sessionSlots
	streams     routes[zh2.StreamRef]
	tickets     routes[zh2.Ticket]
	protocols   []string      // borrowed names during one opening check
	waiting     []uint16      // refused parent commands, in service order
	rejecting   zh2.StreamRef // opening being reset before it has a session
	driver      *urex.Driver
	parent      *h2urex.Binding // nil during manual service
	runtime     *urex.Runtime
	wrapped     bool
	stopping    bool   // admission ends before the first cleanup callback
	openBlocked bool   // a client needs a wake when a session slot becomes free
	revisit     bool   // work arrived after its turn in a manual pass
	collected   uint16 // exclusive end of the slots checked for parent results
	opened      uint16 // exclusive end of client slots admitted during a manual pass
}

const protocolBytes = 1024

// New allocates all WS session, input and output storage before activation.
func New(o Options) (*Binding, error) {
	if o.Sessions == 0 {
		o.Sessions = 32
	}
	if o.InputBytes == 0 {
		o.InputBytes = 65536
	}
	if o.Quantum == 0 {
		o.Quantum = 16
	}
	if o.WriteBytes == 0 {
		o.WriteBytes = 4096
	}
	if o.OpenTimeout == 0 {
		o.OpenTimeout = 5 * time.Second
	}
	if o.CloseTimeout == 0 {
		o.CloseTimeout = 5 * time.Second
	}
	if o.Sessions < 1 || o.Sessions > 65535 || o.InputBytes < 1 || o.InputBytes > 1<<26 || o.Quantum < 1 || o.WriteBytes < 1 || o.WriteBytes > 1<<26 || o.OpenTimeout < 0 || o.CloseTimeout < 0 {
		return nil, zws.ErrOptions
	}
	b := &Binding{
		opts:     o,
		sessions: make([]session, o.Sessions),
		occupied: newSessionSlots(o.Sessions),
	}
	// For one word the occupied mask itself is the candidate set.
	if o.Sessions > 64 {
		b.streams = newRoutes[zh2.StreamRef](o.Sessions)
		b.tickets = newRoutes[zh2.Ticket](2 * o.Sessions)
	}
	if o.Sessions > 1 {
		b.cores = make(map[*zws.Conn]uint16, o.Sessions)
		b.waiting = make([]uint16, 0, o.Sessions)
	}
	var err error
	b.driver, err = urex.NewDriver(urex.DriverOptions{Step: b.Step, Stop: b.stop})
	if err != nil {
		return nil, err
	}
	for i := range b.sessions {
		s := &b.sessions[i]
		s.slot = uint16(i)
		core := o.Core
		core.Wake = func() { b.coreWake(s) }
		core.OnClose = func(c *zws.Conn, e error) {
			if s.phase != published {
				return
			}
			b.Wake()
			if onClose := b.opts.Core.OnClose; onClose != nil {
				onClose(c, e)
			}
		}
		s.core, err = zws.NewConn(zws.ServerRole, core)
		if err != nil {
			return nil, err
		}
		if b.cores != nil {
			b.cores[s.core] = s.slot
		}
		s.discardOpening(zws.ErrClosed)
		s.input = make([]byte, o.InputBytes)
		s.protocol = make([]byte, 0, protocolBytes)
	}
	return b, nil
}

// Wrap installs one WS route into the H2 options before h2urex.New or
// zh2.NewConn. Use the returned options for every parent mounted with this
// binding. Wrap sizes shared subprotocol scratch from the parent's HeaderBytes.
// Header protocol parsing and HTTP flow control remain owned by zh2.
func (b *Binding) Wrap(o zh2.Options) (zh2.Options, error) {
	if b.wrapped {
		return o, zws.ErrTransition
	}
	b.wrapped = true
	b.hooks = o
	if o.CommandBytes == 0 {
		// Resolve zh2's default before composing the two storage budgets.
		o.CommandBytes = 65536
	}
	b.opts.WriteBytes = min(b.opts.WriteBytes, o.CommandBytes)
	// A server can receive a longer list than a client can retain.
	budget := protocolBytes
	if b.opts.Accept != nil {
		if o.HeaderBytes == 0 {
			o.HeaderBytes = 16384 // zh2 default
		}
		budget = max(budget, o.HeaderBytes)
	}
	// RFC 6455 §4.1 requires distinct names. At most 94 are one byte
	// long, so n names with separators need at least 3n - 94 - 1 bytes.
	const visibleASCII = '~' - '!' + 1
	b.protocols = make([]string, (budget+visibleASCII+1)/3)
	o.EnableConnect = true
	o.OnHeaders, o.OnData, o.OnReset, o.OnComplete, o.OnClose, o.Wake = b.headers, b.data, b.reset, b.complete, b.closed, b.changed
	return o, nil
}

// Middleware attaches to the H2 owner constructed with Wrap's options. It
// mounts that same owner's wire provider, both drivers and mandatory cleanup.
// Call parent.Configure before NewRuntime; do not mount the parent separately.
func (b *Binding) Middleware(parent *h2urex.Binding) urex.Middleware {
	if !b.wrapped || b.parent != nil || parent == nil {
		panic("zws/urex: invalid binding assembly")
	}
	b.parent = parent
	h2 := parent.Middleware(b)
	return func(next urex.Handler) urex.Handler { return h2(b.driver.Middleware()(next)) }
}

// BindRuntime records the unique owning Runtime during cold assembly.
func (b *Binding) BindRuntime(r *urex.Runtime) { b.runtime = r }

// BoundRuntime returns the bound Runtime, or nil before assembly.
func (b *Binding) BoundRuntime() *urex.Runtime { return b.runtime }

// Wake schedules the mounted driver when policy or masking entropy changes.
// A manual owner must schedule [Binding.Step] in its own event loop.
func (b *Binding) Wake() { _ = b.driver.Wake() }
func (b *Binding) coreWake(s *session) {
	if s.slot < b.collected && s.visited {
		b.revisit = true
	}
	b.Wake()
	if b.opts.Core.Wake != nil {
		b.opts.Core.Wake()
	}
}

func (b *Binding) changed() {
	b.Wake()
	if b.hooks.Wake != nil {
		b.hooks.Wake()
	}
}

func (b *Binding) data(r zh2.StreamRef, d zh2.DataChunk, end bool) {
	s := b.find(r)
	if s == nil {
		if b.hooks.OnData != nil {
			b.hooks.OnData(r, d, end)
		}
		return
	}
	if s.revoked {
		return
	}
	if s.phase != published {
		b.fail(s, ErrOpening)
		return
	}
	if err := s.receive(d.Bytes(), end, b.opts.Quantum); err != nil {
		b.fail(s, err)
		return
	}
	b.Wake()
}

// Match direct input and admission signals before iox searches wrappers,
// which can allocate interface caches.
func failed(err error) bool {
	return err != iox.ErrMore && err != iox.ErrWouldBlock && iox.IsFailure(err)
}

// Feed borrowed bytes directly only when no earlier input is pending.
// Own the unconsumed suffix before returning to the HTTP/2 callback.
func (s *session) receive(p []byte, end bool, quantum int) error {
	if s.pending == 0 {
		n, err := s.core.Input(p, quantum)
		if failed(err) {
			return err
		}
		p = p[n:]
	}
	if len(p) > len(s.input)-s.pending {
		return zws.ErrBufferFull
	}
	if len(p) != 0 {
		tail := s.inputStart + s.pending
		if tail >= len(s.input) {
			tail -= len(s.input)
		}
		n := copy(s.input[tail:], p)
		copy(s.input, p[n:])
		s.pending += len(p)
	}
	s.inputEnd = s.inputEnd || end
	return nil
}

func (b *Binding) reset(r zh2.StreamRef, code uint32) {
	if s := b.find(r); s != nil {
		if !s.revoked {
			b.fail(s, zws.ErrAbnormal)
		}
		return
	}
	if b.hooks.OnReset != nil && r != b.rejecting {
		b.hooks.OnReset(r, code)
	}
}

func (b *Binding) complete(t zh2.Ticket) {
	if s := b.ticketOwner(t); s != nil {
		// Reset can complete a ticket after its slot was checked,
		// even before that session gets its turn to send.
		if s.slot < b.collected {
			b.revisit = true
		}
		b.Wake()
		return
	}
	if b.hooks.OnComplete != nil {
		b.hooks.OnComplete(t)
	}
}

func (b *Binding) closed(c *zh2.Conn, err error) {
	for i := range b.occupied.each {
		s := &b.sessions[i]
		if s.stream.Connection() == c {
			if s.preserveEnd() {
				b.Wake()
			} else {
				b.fail(s, zws.ErrAbnormal)
			}
		}
	}
	if b.hooks.OnClose != nil {
		b.hooks.OnClose(c, err)
	}
}

// FinalizeConn revokes children before native identity reuse, without callbacks.
// Driver service settles any ordered end and retires the parent tickets.
func (b *Binding) FinalizeConn(conn urex.Conn) {
	if b.runtime == nil {
		return
	}
	e, _ := b.runtime.Endpoint(conn)
	for i := range b.occupied.each {
		s := &b.sessions[i]
		if s.endpoint == e && !s.preserveEnd() {
			s.core.Revoke(zws.ErrAbnormal)
		}
	}
	b.Wake()
}
