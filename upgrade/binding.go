// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

// Package upgrade serves HTTP/1.1 WebSocket Upgrade on a dedicated urex
// byte stream. Each accepted connection carries one server WebSocket.
// Terminate TLS before this listener. Use a separate owner for HTTP/2.
package upgrade

import (
	"errors"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/upgrade/internal/handshake"
)

// ErrOpening reports a malformed or refused opening.
var ErrOpening = errors.New("zws/upgrade: WebSocket opening rejected")

// Request is a read-only view valid for the duration of Accept. Target
// includes the raw query. Host is required. Origin is nil when absent.
// Fields visits all fields in wire order. Offers tests a subprotocol name.
type Request = handshake.Request

// Options provisions a server on one serialized runtime owner.
// Sessions defaults to 16, HeaderBytes to 16 KiB and Quantum to 16 core
// input steps per connection per turn. Both timeouts default to five seconds.
// CloseTimeout starts when the driver first sees a closing session without
// a deadline. The first deadline stays in effect.
//
// Accept runs at most once, after validation and a fresh deadline check.
// A request may offer up to 64 distinct subprotocols.
// Check Host, Target, Origin and any credentials before returning
// an offered subprotocol (at most 1,024 bytes) or the empty string.
// A nil Accept or a returned error refuses the request. Accept must not
// reenter the owner. No extension is negotiated.
//
// OnOpen runs after the local 101 write succeeds and releases its storage.
// OnOpenError reports opening failures after urex admits the endpoint.
// After a successful response write, the driver checks the opening deadline
// again. A late result gives [zws.ErrDeadline], even if the peer received
// the response. For an on-time 403, OnOpenError receives the original Accept
// error, even if it wraps an iox retry signal. A nil Accept gives [ErrOpening].
//
// If the driver's policy check fails before collection, OnOpenError
// receives the policy error. A disconnect without a known cause reports
// [zws.ErrAbnormal], including during shutdown.
// If input ends while a 101 response is pending, OnOpenError reports
// [zws.ErrAbnormal] and the binding skips OnOpen.
// If all session slots are occupied, the driver reports [zws.ErrClosed]
// even if the transport has since closed. The runtime handles connections
// refused by its admission policy before they reach this binding.
//
// Core callbacks follow [zws.Options]. A send ticket reports the write's
// byte counts and error even if OnClose reports a different cause.
// Supply both Policy and its Check method to use custom admission and
// resumption rules. Match the policy resident capacity to Sessions.
type Options struct {
	Sessions, HeaderBytes, Quantum int
	OpenTimeout, CloseTimeout      time.Duration
	Core                           zws.Options
	Accept                         func(urex.Endpoint, Request) (string, error)
	OnOpen                         func(Session)
	OnOpenError                    func(urex.Endpoint, error)
	Policy                         urex.RuntimePolicy
	Check                          func(urex.Endpoint, urex.Frontier) error
}

// Binding owns the byte stream and driver for one runtime. Configure and
// mount it before constructing the runtime. Serialize all calls on that owner.
type Binding struct {
	opts         Options
	stream       *urex.ByteStream
	driver       *urex.Driver
	runtime      *urex.Runtime
	active, free *resident
	rejected     []urex.Endpoint
	mounted      bool
	stopping     bool
	lastWait     *resident // tail of the active prefix waiting for an output record
}

const recordBytes = 8192

// New allocates all per-connection buffers and command slots.
func New(o Options) (*Binding, error) {
	if o.Sessions == 0 {
		o.Sessions = 16
	}
	if o.HeaderBytes == 0 {
		o.HeaderBytes = 16384
	}
	if o.Quantum == 0 {
		o.Quantum = 16
	}
	if o.OpenTimeout == 0 {
		o.OpenTimeout = 5 * time.Second
	}
	if o.CloseTimeout == 0 {
		o.CloseTimeout = 5 * time.Second
	}
	n := o.Sessions
	if n < 1 || n > 65535 || o.HeaderBytes < 1 || o.HeaderBytes > 1<<20 || o.Quantum < 1 || o.OpenTimeout < 0 || o.CloseTimeout < 0 || (o.Policy == nil) != (o.Check == nil) {
		return nil, zws.ErrOptions
	}
	if o.Policy == nil {
		p, err := urex.NewPolicy(urex.PolicyOptions[struct{}]{
			Residents: n, Inbound: n, Reservations: n * 16, ControlReservations: n * 4,
			Budget:         urex.Resources{Bytes: n * 2 * recordBytes, Blocks: n * 2, Records: n, Spans: n, Requests: n * 8, Receipts: n, Waiters: n},
			ControlReserve: urex.Resources{Requests: n * 2},
		})
		if err != nil {
			return nil, err
		}
		o.Policy, o.Check = p, p.Check
	}
	b := &Binding{opts: o, rejected: make([]urex.Endpoint, 0, n)}
	var err error
	b.driver, err = urex.NewDriver(urex.DriverOptions{Step: b.step, Stop: b.stop})
	if err != nil {
		return nil, err
	}
	core := o.Core
	core.Wake = func() {
		b.Wake()
		if wake := b.opts.Core.Wake; wake != nil {
			wake()
		}
	}
	pool := make([]resident, n)
	for i := range pool {
		s := &pool[i]
		s.core, err = zws.NewConn(zws.ServerRole, core)
		if err != nil {
			return nil, err
		}
		s.opening = handshake.New(o.HeaderBytes)
		s.next, b.free = b.free, s
	}
	b.stream, err = urex.NewByteStream(urex.ByteStreamOptions{
		Residents: n, Blocks: 1, Records: 1, InputBlocks: 1, MaxRecord: recordBytes,
		OnOpen: b.open, OnData: b.input, OnEnd: b.end,
		OnReceipt: func(urex.Receipt) { b.Wake() },
	})
	if err != nil {
		return nil, err
	}
	return b, nil
}

// Configure selects the binding's wire provider and policy. A configured
// wire provider or conflicting policy returns [zws.ErrOptions].
func (b *Binding) Configure(o urex.RuntimeOptions) (urex.RuntimeOptions, error) {
	if o.Stream != nil || o.Framed != nil || o.Policy != nil && o.Policy != b.opts.Policy {
		return o, zws.ErrOptions
	}
	o.Stream, o.Policy = b.stream, b.opts.Policy
	return o, nil
}

// Middleware mounts this binding once. The runtime discovers its driver
// and finalizer even if another handler consumes ordinary notifications.
func (b *Binding) Middleware() urex.Middleware {
	if b.mounted {
		panic("zws/upgrade: binding already mounted")
	}
	b.mounted = true
	return func(next urex.Handler) urex.Handler {
		return &handler{Handler: next, children: [2]any{b.driver.Middleware()(next), b}}
	}
}

type handler struct {
	urex.Handler
	children [2]any
}

func (h *handler) RuntimeChildren() []any { return h.children[:] }

// BindRuntime records the runtime selected by the handler graph.
func (b *Binding) BindRuntime(r *urex.Runtime) { b.runtime = r }

// BoundRuntime reports the bound runtime or nil before setup.
func (b *Binding) BoundRuntime() *urex.Runtime { return b.runtime }

// Wake requests another owner turn, for example after returning custom
// policy credits. It must be called on the serialized runtime owner.
func (b *Binding) Wake() { _ = b.driver.Wake() }

// New connections and refills follow the writers that already waited.
func (b *Binding) firstFresh() **resident {
	if b.lastWait != nil {
		return &b.lastWait.next
	}
	return &b.active
}

func (b *Binding) open(e urex.Endpoint, a urex.Admission) {
	if b.free == nil || a.Outbound {
		// A closed connection can still have unreturned application tickets.
		b.rejected = append(b.rejected, e)
	} else {
		s := b.free
		link := b.firstFresh()
		b.free, s.next, *link = s.next, *link, s
		s.exchange = exchange{endpoint: e, conn: a.Conn, deadline: time.Now().Add(b.opts.OpenTimeout)}
	}
	b.Wake()
}

func (b *Binding) find(e urex.Endpoint) *resident {
	for s := b.active; s != nil; s = s.next {
		if s.endpoint == e && !s.detached {
			return s
		}
	}
	return nil
}

func (b *Binding) input(e urex.Endpoint, chunk urex.StreamChunk) {
	s := b.find(e)
	if s == nil || s.failure != nil {
		return
	}
	// A single native input block cannot be refilled while this loan is live.
	s.loan, s.failure = chunk.Retain()
	if s.failure == nil {
		s.input = s.loan.Data()
	} else {
		// The stream has consumed these bytes. A later turn cannot retry
		// the loan, and another driver may run before ours.
		if iox.IsWouldBlock(s.failure) {
			s.failure = zws.ErrBufferFull
		}
		s.revoke()
	}
	b.Wake()
}

func (b *Binding) end(e urex.Endpoint, d urex.Direction) {
	if s := b.find(e); s != nil {
		if d == urex.Input {
			s.inputEOF = true
			// A retained suffix prevents another receive. At EOF no
			// unread bytes can supply the missing peer Close.
			switch {
			case s.published && s.core.Phase() == zws.WsPhaseOpen:
				// Stop commands now. Collect prior writes before InputEnd.
				s.live = nil
			case s.response != nil && s.rejection == nil:
				// A pending 101 can no longer open a usable session.
				s.revoke()
			}
		} else {
			s.outputEOF = true
		}
		b.Wake()
	}
}

// Revoke access now and leave callbacks and settlement to the driver.
func (s *resident) revoke() {
	if s.failure == nil {
		s.failure = zws.ErrAbnormal
	}
	if s.published {
		s.core.Revoke(s.failure)
	}
}

// FinalizeConn revokes the exact admission before descriptor reuse. User
// callbacks and settlement of outstanding receipts run on the driver.
func (b *Binding) FinalizeConn(c urex.Conn) {
	for s := b.active; s != nil; s = s.next {
		if s.conn == c && !s.detached {
			s.detached = true
			s.live = nil
			if !(s.ending && s.inputEOF && s.outputEOF) {
				s.revoke()
			}
			b.Wake()
			return
		}
	}
}
