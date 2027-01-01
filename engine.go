// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"errors"
	"time"
)

var (
	ErrOptions    = errors.New("zws: invalid options")
	ErrStale      = errors.New("zws: stale capability")
	ErrTransition = errors.New("zws: invalid transition")
	ErrDeadline   = errors.New("zws: deadline expired")
	ErrAbnormal   = errors.New("zws: transport ended without close handshake")
)

// Chunk is a callback-scoped, read-only message view. Begin and End delimit a
// message, independently of transport chunks or WebSocket fragments. Data is
// provisional until End: a later UTF-8 error cannot undo application effects.
type Chunk struct {
	Opcode     uint8
	Data       []byte
	Begin, End bool
}

// Event identifies a typed application edge. Receive is false at Send/Ping admission.
// Check must be pure and must not reenter the connection. A send rejection admits
// nothing. At receive edges, Check must return nil or a terminal failure, never
// [iox.ErrWouldBlock] or [iox.ErrMore]: consumed bytes cannot be retried, and rejection aborts
// the connection. Check does not suspend receive delivery.
type Event struct {
	Connection *Conn
	Receive    bool
	Chunk      Chunk
}

// Options provisions bounded storage before use. Zero sizes select defaults;
// AssemblyBytes zero selects streaming, otherwise only OnMessage is delivered.
// Mask supplies a fresh unpredictable key for each client frame. It must be
// nonblocking, allocation-free and must not reenter the connection. After
// ErrWouldBlock its provider wakes the owner when entropy is available.
// No entropy source is hidden in the core. Check follows the [Event] contract.
// Notification callbacks run synchronously and may Send, Ping, Close or Abort,
// but must not reenter input, output or Reuse. OnComplete may Return its ticket.
// OnPong and OnPeerClose payloads are read-only borrows valid only during their
// callbacks. OnPeerClose observes Closing before a peer-initiated close cancels
// queued commands. If OnComplete calls Abort during cancellation, the cause is
// fixed immediately. All queued cancellation callbacks return before OnClose.
// If the transport still holds a frame, OnComplete for that frame can run
// after OnClose. Wake schedules service, including an output check when a
// peer Close makes an EOF-only output available. Do not reenter from Wake.
type Options struct {
	MaxMessage, Commands, SendBytes, ChunkBytes, AssemblyBytes int
	Mask                                                       func() ([4]byte, error)
	Check                                                      func(Event) error
	OnChunk                                                    func(*Conn, Chunk)
	OnMessage                                                  func(*Conn, Message)
	OnPeerClose                                                func(*Conn, uint16, []byte)
	OnPong                                                     func(*Conn, []byte)
	OnComplete                                                 func(Ticket)
	OnClose                                                    func(*Conn, error)
	Wake                                                       func()
}

// Conn is a reusable WebSocket engine over an established ordered transport.
// NewConn allocates storage. Serialize calls on the connection, its tickets and its output.
// Input never modifies caller bytes; no method sleeps or starts a goroutine.
type Conn struct {
	opts  Options
	role  Role
	phase WsPhase
	// One-based links identify queued commands. Zero ends the queue.
	head, tail uint16
	freeFrom   uint16 // zero-based lower bound on the next free slot

	generation uint64
	// Count tickets per generation. Completion leaves a slot occupied until Return.
	admitted, returned uint64

	err                                                                             error
	canceling, notified                                                             bool
	deadline                                                                        time.Time
	commands                                                                        []sendSlot
	input                                                                           inputState
	scratch, assembly                                                               []byte
	messageOpcode                                                                   uint8
	messageBytes                                                                    uint64
	messageOpen, messageBegin                                                       bool
	utf                                                                             utf8State
	pong, closePayload                                                              [125]byte
	pongN, closeN                                                                   int
	pongPending, closePending, closeRequested, closeSent, closeReceived, inputEnded bool
	outputEnded                                                                     bool
	out                                                                             outputState
	control                                                                         [139]byte
}

// NewConn creates an already-established protocol endpoint. Transport opening
// belongs to its binding; callers must not feed bytes before opening succeeds.
func NewConn(role Role, o Options) (*Conn, error) {
	if o.MaxMessage == 0 {
		o.MaxMessage = 1 << 20
	}
	if o.Commands == 0 {
		o.Commands = 8
	}
	if o.SendBytes == 0 {
		o.SendBytes = 16384
	}
	if o.ChunkBytes == 0 {
		o.ChunkBytes = 4096
	}
	if role > ClientRole || role == ClientRole && o.Mask == nil || o.MaxMessage < 1 || o.MaxMessage > 1<<30 ||
		o.Commands < 1 || o.Commands > 65535 || o.SendBytes < 1 || o.SendBytes > 1<<26 ||
		o.ChunkBytes < 1 || o.ChunkBytes > 1<<20 || o.AssemblyBytes < 0 || o.AssemblyBytes > o.MaxMessage {
		return nil, ErrOptions
	}
	c := &Conn{opts: o, role: role, generation: 1, commands: make([]sendSlot, o.Commands),
		scratch: make([]byte, o.ChunkBytes), assembly: make([]byte, 0, o.AssemblyBytes)}
	// A server with a mask provider can be reused as a client.
	slotSize := FrameSize(min(o.MaxMessage, o.SendBytes), o.Mask != nil)
	for i := range c.commands {
		c.commands[i].data = make([]byte, 0, slotSize)
	}
	return c, nil
}

// Role returns the client or server role set by NewConn or Reuse.
func (c *Conn) Role() Role { return c.role }

// Phase returns the logical session phase; Closed does not imply retirement.
func (c *Conn) Phase() WsPhase { return c.phase }

// Err returns the fixed terminal result, or nil before failure or after clean close.
func (c *Conn) Err() error { return c.err }

// Retired reports whether the connection has delivered any registered close
// notification, released its output and received every ticket back from the caller.
// After Revoke, the owner must call Abort to finish closing before reuse.
func (c *Conn) Retired() bool {
	return c.notified && !c.out.live && c.admitted == c.returned
}

// Reuse resets a retired endpoint without allocating. Old capabilities remain stale.
func (c *Conn) Reuse(role Role) error {
	if !c.Retired() || role > ClientRole || role == ClientRole && c.opts.Mask == nil || c.generation == ^uint64(0) {
		return ErrTransition
	}
	o, commands, scratch, assembly, gen := c.opts, c.commands, c.scratch, c.assembly, c.generation+1
	*c = Conn{opts: o, commands: commands, scratch: scratch, assembly: assembly[:0], role: role, generation: gen}
	return nil
}

func (c *Conn) wake() {
	if c.opts.Wake != nil {
		c.opts.Wake()
	}
}
func (c *Conn) check(receive bool, chunk Chunk) error {
	if c.opts.Check != nil {
		return c.opts.Check(Event{c, receive, chunk})
	}
	return nil
}

// Abort fixes a terminal failure and cancels unexposed commands. Exposed output
// remains immutable until the transport releases it and reports its final result.
// Abort(nil) is abnormal closure; only the close handshake can succeed.
func (c *Conn) Abort(err error) {
	if err == nil {
		err = ErrAbnormal
	}
	c.finish(err)
}

// Revoke rejects further commands immediately without invoking callbacks.
// Finalizers follow it with Abort from normal owner service to settle work.
func (c *Conn) Revoke(err error) {
	if c.phase != WsPhaseClosed {
		if err == nil {
			err = ErrAbnormal
		}
		c.phase, c.err = WsPhaseClosed, err
	}
}

func (c *Conn) finish(err error) {
	changed := c.phase != WsPhaseClosed
	if changed {
		c.phase, c.err = WsPhaseClosed, err
	}
	c.settleClose(changed)
}

// A callback can turn a handshake into an abort. The outer call owns the
// remaining cancellations and observes the final phase after they return.
func (c *Conn) settleClose(wake bool) {
	if c.canceling || c.notified {
		return
	}
	if c.head != 0 {
		c.canceling = true
		c.cancelUnexposed()
		c.canceling = false
		wake = true
	}
	if wake {
		c.wake()
	}
	if c.phase == WsPhaseClosed {
		c.notified = true
		if c.opts.OnClose != nil {
			c.opts.OnClose(c, c.err)
		}
	}
}

func (c *Conn) cancelUnexposed() {
	// Detach the nonempty queue before callbacks. A single queued command
	// needs no scan. For larger queues preserve physical slot order.
	head, tail := c.head, c.tail
	c.head, c.tail = 0, 0
	if head == tail {
		c.complete(int(head-1), ErrClosed)
		return
	}
	for i := range c.commands {
		if c.commands[i].used && !c.commands[i].done && (!c.out.live || c.out.command != i) {
			c.complete(i, ErrClosed)
		}
	}
}

// InputEnd records ordered EOF. A peer Close may precede our response completion.
// Missing peer Close or a truncated frame is an abnormal terminal result.
func (c *Conn) InputEnd() {
	if c.phase == WsPhaseClosed {
		return
	}
	c.inputEnded = true
	if !c.closeReceived || c.input.headerN != 0 {
		c.Abort(ErrAbnormal)
		return
	}
	c.maybeClosed()
}
func (c *Conn) maybeClosed() {
	if c.closeSent && c.closeReceived && c.inputEnded && c.outputEnded {
		c.finish(nil)
	}
}

// Deadline returns the original close deadline, or zero outside Closing.
func (c *Conn) Deadline() time.Time {
	if c.phase != WsPhaseClosing {
		return time.Time{}
	}
	return c.deadline
}

// SetDeadline records the first nonzero deadline supplied while closing.
// It wakes the owner only when it installs that deadline.
func (c *Conn) SetDeadline(t time.Time) {
	if c.phase == WsPhaseClosing && c.deadline.IsZero() && !t.IsZero() {
		c.deadline = t
		c.wake()
	}
}

// Tick applies an owner's clock observation without waiting.
func (c *Conn) Tick(t time.Time) {
	if c.phase == WsPhaseClosing && !c.deadline.IsZero() && !t.Before(c.deadline) {
		c.Abort(ErrDeadline)
	}
}
