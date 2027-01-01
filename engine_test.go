// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/internal/testalloc"
)

func mask() ([4]byte, error) { return [4]byte{1, 2, 3, 4}, nil } // Deterministic test entropy only.
func engine(t testing.TB, role zws.Role, o zws.Options) *zws.Conn {
	t.Helper()
	if o.Mask == nil {
		o.Mask = mask
	}
	c, e := zws.NewConn(role, o)
	if e != nil {
		t.Fatal(e)
	}
	return c
}
func wsframe(fin bool, op uint8, p []byte, masked bool) []byte {
	b := make([]byte, zws.FrameSize(len(p), masked))
	zws.EncodeFrame(b, fin, op, masked, [4]byte{7, 3, 5, 1}, p)
	return b
}
func feed(t testing.TB, c *zws.Conn, p []byte, split int) {
	t.Helper()
	for len(p) > 0 {
		q := p[:min(len(p), split)]
		n, err := c.Input(q, 2)
		if err != nil && err != iox.ErrMore && err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatal("no input progress")
		}
		p = p[n:]
	}
}
func flush(t testing.TB, c *zws.Conn) []byte {
	t.Helper()
	o, e := c.NextOutput()
	if e != nil {
		t.Fatal(e)
	}
	p := append([]byte(nil), o.Bytes()...)
	if e = o.Accept(); e != nil {
		t.Fatal(e)
	}
	if e = o.Advance(len(p), nil); e != nil {
		t.Fatal(e)
	}
	return p
}

func TestCoreStreamingRolesAndFragments(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		for _, split := range []int{1, 3, 4096} {
			var got []byte
			begins, ends := 0, 0
			c := engine(t, role, zws.Options{ChunkBytes: 2, OnChunk: func(_ *zws.Conn, x zws.Chunk) {
				got = append(got, x.Data...)
				if x.Begin {
					begins++
				}
				if x.End {
					ends++
				}
			}})
			masked := role == zws.ServerRole
			wire := append(wsframe(false, zws.OpText, []byte{0xf0, 0x9f}, masked), wsframe(true, zws.OpPing, []byte("ping"), masked)...)
			wire = append(wire, wsframe(false, zws.OpContinuation, nil, masked)...)
			wire = append(wire, wsframe(true, zws.OpContinuation, []byte{0x8c, 0x8d}, masked)...)
			before := append([]byte(nil), wire...)
			feed(t, c, wire, split)
			if !bytes.Equal(before, wire) || string(got) != "🌍" || begins != 1 || ends != 1 {
				t.Fatalf("role %v split %d: %q begin=%d end=%d", role, split, got, begins, ends)
			}
			f, _, err := zws.ParseFrame(flush(t, c))
			if err != nil || f.Opcode != zws.OpPong || string(f.Payload) != "ping" || f.Masked != (role == zws.ClientRole) {
				t.Fatalf("pong %+v %v", f, err)
			}
		}
	}
}

func TestInputPair(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		masked := role == zws.ServerRole
		body := bytes.Repeat([]byte("abcdefg"), 19)
		wire := wsframe(false, zws.OpBinary, body, masked)
		header := len(wire) - len(body)
		want := append(body, "end"...)
		wire = append(wire, wsframe(true, zws.OpPong, []byte("ok"), masked)...)
		wire = append(wire, wsframe(true, zws.OpContinuation, []byte("end"), masked)...)
		// Stop halfway through the next header. A split cannot turn this
		// wait into an extra parser step or change a guard's chunk.
		wire = append(wire, 0x82)
		for cut := 0; cut <= len(wire); cut++ {
			a, b := bytes.Clone(wire[:cut]), bytes.Clone(wire[cut:])
			var got []byte
			var pongs, chunks int
			c := engine(t, role, zws.Options{
				Commands: 1, SendBytes: 16, ChunkBytes: 7,
				Check: func(e zws.Event) error {
					if !e.Chunk.End && len(e.Chunk.Data) != 7 {
						t.Fatalf("cut %d split chunk %q", cut, e.Chunk.Data)
					}
					return nil
				},
				OnChunk: func(_ *zws.Conn, x zws.Chunk) {
					if x.Begin != (chunks == 0) || x.End != (chunks == 19) || cap(x.Data) != len(x.Data) {
						t.Fatalf("cut %d chunk %d: %+v", cut, chunks, x)
					}
					chunks++
					got = append(got, x.Data...)
				},
				OnPong: func(_ *zws.Conn, p []byte) {
					if string(p) != "ok" || chunks != 19 {
						t.Fatalf("cut %d pong %q after %d chunks", cut, p, chunks)
					}
					pongs++
				},
			})
			// Two header steps, then one payload step.
			n, err := c.InputPair(a, b, 3)
			if n != header+7 || err != iox.ErrMore || chunks != 1 {
				t.Fatalf("role %d cut %d: %d %v, chunks %d", role, cut, n, err, chunks)
			}
			m, err := c.InputPair(a[min(n, cut):], b[max(n-cut, 0):], 32)
			if n+m != len(wire) || err != iox.ErrWouldBlock || pongs != 1 || chunks != 20 || !bytes.Equal(got, want) {
				t.Fatalf("role %d cut %d: %d %v, pongs %d, chunks %d", role, cut, n+m, err, pongs, chunks)
			}
			if !bytes.Equal(a, wire[:cut]) || !bytes.Equal(b, wire[cut:]) {
				t.Fatalf("input changed at cut %d", cut)
			}
		}
	}
}

func TestInputPairStopsAtGuard(t *testing.T) {
	reject := errors.New("rejected")
	checked := 0
	c := engine(t, zws.ServerRole, zws.Options{
		ChunkBytes: 4,
		Check: func(e zws.Event) error {
			checked++
			if string(e.Chunk.Data) != "abcd" {
				t.Fatalf("guard saw %q", e.Chunk.Data)
			}
			return reject
		},
		OnChunk: func(*zws.Conn, zws.Chunk) { t.Fatal("rejected chunk delivered") },
	})
	wire := wsframe(true, zws.OpBinary, []byte("abcdef"), true)
	if n, err := c.InputPair(wire[:1], wire[1:], 0); n != 0 || err != iox.ErrMore {
		t.Fatalf("zero budget: %d %v", n, err)
	}
	// The first step spans the cut. The second runs out of mask bytes.
	if n, err := c.InputPair(wire[:1], wire[1:4], 2); n != 4 || err != iox.ErrWouldBlock {
		t.Fatalf("partial key: %d %v", n, err)
	}
	// Finish the key, then join only the first four payload bytes.
	if n, err := c.InputPair(wire[4:7], wire[7:], 3); n != 6 || err != reject || checked != 1 {
		t.Fatalf("guard: %d %v, checked %d", n, err, checked)
	}
	if n, err := c.InputPair(wire[10:11], wire[11:], 1); n != 0 || err != zws.ErrClosed {
		t.Fatalf("closed: %d %v", n, err)
	}
}

func TestCoreLargeFrameAndAtomicAssembly(t *testing.T) {
	p := bytes.Repeat([]byte("a"), 70000)
	n := 0
	c := engine(t, zws.ServerRole, zws.Options{ChunkBytes: 3, OnChunk: func(_ *zws.Conn, x zws.Chunk) { n += len(x.Data) }})
	feed(t, c, wsframe(true, zws.OpBinary, p, true), 1000)
	if n != len(p) {
		t.Fatal(n)
	}
	messages := 0
	c = engine(t, zws.ServerRole, zws.Options{AssemblyBytes: 8, OnMessage: func(_ *zws.Conn, m zws.Message) {
		messages++
		if string(m.Payload) != "good" {
			t.Fatal(string(m.Payload))
		}
	}})
	feed(t, c, wsframe(true, zws.OpText, []byte("good"), true), 1)
	bad := wsframe(true, zws.OpText, []byte{'a', 0xf0, 0x80, 0x80, 0x80}, true)
	if _, err := c.Input(bad, 100); err != zws.ErrProtocolViolation || messages != 1 {
		t.Fatalf("%v messages %d", err, messages)
	}
}

func TestCoreInvalidInput(t *testing.T) {
	// Match the mask to the receiving role so each case reaches its own rule.
	for _, tc := range []struct {
		name string
		role zws.Role
		wire []byte
		want error
	}{
		{"reserved bits", zws.ClientRole, []byte{0xc2, 0}, zws.ErrReservedBits},
		{"reserved opcode", zws.ClientRole, []byte{0x83, 0}, zws.ErrProtocolViolation},
		{"missing mask", zws.ServerRole, []byte{0x82, 0}, zws.ErrProtocolViolation},
		{"unexpected mask", zws.ClientRole, []byte{0x82, 0x80, 1, 2, 3, 4}, zws.ErrProtocolViolation},
		{"nested data", zws.ServerRole, []byte{0x02, 0x80, 1, 2, 3, 4, 0x82, 0x80, 1, 2, 3, 4}, zws.ErrProtocolViolation},
		{"unexpected continuation", zws.ServerRole, []byte{0x80, 0x80, 1, 2, 3, 4}, zws.ErrProtocolViolation},
		{"empty final continuation of incomplete text", zws.ClientRole, []byte{0x01, 1, 0xe2, 0x80, 0}, zws.ErrProtocolViolation},
		{"nonminimal 16", zws.ClientRole, []byte{0x82, 126, 0, 1}, zws.ErrProtocolViolation},
		{"nonminimal 64", zws.ClientRole, []byte{0x82, 127, 0, 0, 0, 0, 0, 0, 255, 255}, zws.ErrProtocolViolation},
		{"length high bit", zws.ClientRole, []byte{0x82, 127, 0x80, 0, 0, 0, 0, 0, 0, 0}, zws.ErrProtocolViolation},
		{"long ping", zws.ClientRole, []byte{0x89, 126, 0, 126}, zws.ErrPayloadLimit},
		{"fragmented ping", zws.ClientRole, []byte{0x09, 0}, zws.ErrPayloadLimit},
		{"truncated close code", zws.ClientRole, []byte{0x88, 1, 3}, zws.ErrProtocolViolation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := engine(t, tc.role, zws.Options{})
			n, err := c.Input(tc.wire, 100)
			if n != len(tc.wire) || err != tc.want || c.Err() != tc.want || !c.Retired() {
				t.Fatalf("consumed %d of %d, error %v, terminal %v, retired %v", n, len(tc.wire), err, c.Err(), c.Retired())
			}
		})
	}
	for _, p := range [][]byte{{0xc0, 0x80}, {0xe0, 0x9f, 0x80}, {0xed, 0xa0, 0x80}, {0xf4, 0x90, 0x80, 0x80}, {0xe2}, {0x80}} {
		c := engine(t, zws.ClientRole, zws.Options{ChunkBytes: 1})
		wire := wsframe(true, zws.OpText, p, false)
		_, err := c.Input(wire, 100)
		if err != zws.ErrProtocolViolation {
			t.Errorf("UTF8 %x: %v", p, err)
		}
	}
	c := engine(t, zws.ServerRole, zws.Options{MaxMessage: 1})
	if _, err := c.Input(wsframe(true, zws.OpBinary, []byte("xx"), true), 100); err != zws.ErrMessageTooLong {
		t.Fatal(err)
	}
	c = engine(t, zws.ServerRole, zws.Options{AssemblyBytes: 1})
	if _, err := c.Input(wsframe(true, zws.OpBinary, []byte("xx"), true), 100); err != zws.ErrBufferFull {
		t.Fatal(err)
	}
}

func TestCoreCallbackStopsInputAtMessageBoundary(t *testing.T) {
	for _, payload := range []string{"", "é", "\u0800"} {
		calls := 0
		c := engine(t, zws.ClientRole, zws.Options{
			AssemblyBytes: 8, ChunkBytes: 1,
			OnMessage: func(c *zws.Conn, m zws.Message) {
				calls++
				if string(m.Payload) != payload {
					t.Fatalf("message %q, want %q", m.Payload, payload)
				}
				c.Abort(nil)
			},
		})
		first := wsframe(true, zws.OpText, []byte(payload), false)
		wire := append(first, wsframe(true, zws.OpText, []byte("later"), false)...)
		if n, err := c.Input(wire, 0); n != 0 || err != iox.ErrMore || calls != 0 {
			t.Fatalf("without budget consumed %d, error %v, calls %d", n, err, calls)
		}
		n, err := c.Input(wire, 16)
		if n != len(first) || err != zws.ErrAbnormal || calls != 1 || !c.Retired() {
			t.Fatalf("consumed %d, error %v, calls %d", n, err, calls)
		}
		if n, err := c.Input(wire[n:], 16); n != 0 || err != zws.ErrClosed {
			t.Fatalf("after abort consumed %d, error %v", n, err)
		}
	}
}

func TestCoreAdmissionAndReuse(t *testing.T) {
	if _, err := zws.NewConn(zws.ClientRole, zws.Options{}); err != zws.ErrOptions {
		t.Fatalf("client without a mask provider returned %v", err)
	}
	c := engine(t, zws.ServerRole, zws.Options{Commands: 1, SendBytes: 2})
	if _, err := c.Send(zws.OpText, []byte{0xff}); err != zws.ErrProtocolViolation {
		t.Fatal(err)
	}
	if _, err := c.Ping(make([]byte, 126)); err != zws.ErrPayloadLimit {
		t.Fatal(err)
	}
	if _, err := c.Send(zws.OpBinary, []byte("abc")); err != zws.ErrPayloadLimit {
		t.Fatal(err)
	}
	if err := c.Close(zws.CloseNormal, []byte{0xff}, time.Time{}); err != zws.ErrProtocolViolation {
		t.Fatal(err)
	}
	ticket, err := c.Send(zws.OpBinary, []byte("ab"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Advance(len(out.Bytes())+1, nil); err != zws.ErrTransition {
		t.Fatal(err)
	}
	c.Revoke(nil)
	if out.Accept() != zws.ErrClosed || ticket.Return() != iox.ErrWouldBlock {
		t.Fatal("revoked output must settle before ticket return")
	}
	c.Abort(nil)
	cause := errors.New("writer stopped")
	if err := out.Advance(3, cause); err != nil {
		t.Fatal(err)
	}
	r, ok := ticket.Observe()
	if !ok || !r.Done || r.Err != cause || r.WireWritten != 3 || r.Written != 1 {
		t.Fatalf("failed write %+v, live %v", r, ok)
	}
	if ticket.Return() != nil || c.Err() != zws.ErrAbnormal || c.Close(zws.CloseNormal, nil, time.Time{}) != zws.ErrClosed {
		t.Fatal("return changed the original terminal outcome")
	}
	c.InputEnd()
	if _, err := c.NextOutput(); err != zws.ErrClosed || !c.Deadline().IsZero() || c.Err() != zws.ErrAbnormal {
		t.Fatal("late EOF changed the failed endpoint")
	}
	if c.Reuse(zws.ClientRole) != nil || c.Role() != zws.ClientRole || c.Err() != nil {
		t.Fatal("failed to start a fresh client generation")
	}
	if _, ok := ticket.Observe(); ok || ticket.Return() != zws.ErrStale || out.Accept() != zws.ErrStale || out.Advance(0, nil) != zws.ErrStale {
		t.Fatal("old commands reached the new generation")
	}
}

func TestCoreDelayedPongMask(t *testing.T) {
	ready, wakes := false, 0
	c := engine(t, zws.ClientRole, zws.Options{
		Mask: func() ([4]byte, error) {
			if !ready {
				return [4]byte{}, iox.ErrWouldBlock
			}
			return mask()
		},
		Wake: func() { wakes++ },
	})
	feed(t, c, wsframe(true, zws.OpPing, []byte("one"), false), 1)
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock || wakes != 1 {
		t.Fatalf("waiting for mask returned %v, wakes %d", err, wakes)
	}
	ready = true
	pong, _, err := zws.ParseFrame(flush(t, c))
	if err != nil || !pong.Masked || pong.Opcode != zws.OpPong || string(pong.Payload) != "one" {
		t.Fatalf("pong %+v, error %v", pong, err)
	}
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatal("unexpected output after Pong", err)
	}
}

func TestCoreEmptyMessageCheck(t *testing.T) {
	denied := errors.New("empty message")
	c := engine(t, zws.ClientRole, zws.Options{
		Check: func(e zws.Event) error {
			if e.Receive && e.Chunk.Begin && e.Chunk.End && len(e.Chunk.Data) == 0 {
				return denied
			}
			return nil
		},
		OnChunk: func(*zws.Conn, zws.Chunk) { t.Fatal("rejected chunk published") },
	})
	if n, err := c.Input(wsframe(true, zws.OpBinary, nil, false), 1); n != 2 || err != denied || c.Err() != denied {
		t.Fatalf("consumed %d, error %v, terminal %v", n, err, c.Err())
	}
}

func TestCoreGuardAndControlPressure(t *testing.T) {
	denied := errors.New("denied")
	c := engine(t, zws.ServerRole, zws.Options{Check: func(zws.Event) error { return denied }})
	if _, err := c.Send(zws.OpText, []byte("x")); err != denied {
		t.Fatal(err)
	}
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatal("denied send changed output")
	}
	if _, err := c.Input(wsframe(true, zws.OpText, []byte("x"), true), 10); err != denied || c.Err() != denied {
		t.Fatal(err)
	}
	c = engine(t, zws.ServerRole, zws.Options{Commands: 1})
	_, _ = c.Send(zws.OpBinary, []byte("queued"))
	feed(t, c, wsframe(true, zws.OpPing, []byte("one"), true), 1)
	feed(t, c, wsframe(true, zws.OpPing, []byte("two"), true), 1)
	o, _ := c.NextOutput()
	f, _, err := zws.ParseFrame(append([]byte(nil), o.Bytes()...))
	if err != nil || f.Opcode != zws.OpPong || string(f.Payload) != "two" {
		t.Fatal("reserved pong capacity")
	}
	before := append([]byte(nil), o.Bytes()...)
	feed(t, c, wsframe(true, zws.OpPing, []byte("three"), true), 1)
	if !bytes.Equal(before, o.Bytes()) {
		t.Fatal("pending ping mutated exposed pong")
	}
	_ = o.Advance(len(o.Bytes()), nil)
	f, _, err = zws.ParseFrame(flush(t, c))
	if err != nil || f.Opcode != zws.OpPong || string(f.Payload) != "three" {
		t.Fatal("lost pending pong")
	}
}

func TestCoreSendOwnershipAndProgress(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		c := engine(t, role, zws.Options{Commands: 1, SendBytes: 16})
		p := []byte("payload")
		ticket, err := c.Send(zws.OpBinary, p)
		if err != nil {
			t.Fatal(err)
		}
		clear(p)
		if r, ok := ticket.Observe(); !ok || r.Done || !r.Released {
			t.Fatalf("admission %+v %t", r, ok)
		}
		if _, err = c.Send(zws.OpBinary, nil); err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
		o, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		same, _ := c.NextOutput()
		if same != o {
			t.Fatal("duplicate output")
		}
		wire := append([]byte(nil), o.Bytes()...)
		f, _, e := zws.ParseFrame(wire)
		if e != nil || string(f.Payload) != "payload" {
			t.Fatalf("%+v %v", f, e)
		}
		_ = o.Accept()
		_ = o.Accept()
		n := len(o.Bytes()) - 3
		want := append([]byte(nil), o.Bytes()[n:]...)
		if err = o.Advance(n, iox.ErrWouldBlock); err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
		if !bytes.Equal(o.Bytes(), want) {
			t.Fatal("lost output suffix")
		}
		boom := errors.New("write failed")
		if err = o.Advance(1, boom); err != nil {
			t.Fatal(err)
		}
		r, ok := ticket.Observe()
		if !ok || !r.Done || !r.Released || r.Written != 5 || r.WireWritten != n+1 || r.Err != boom {
			t.Fatalf("%+v", r)
		}
		if c.Retired() {
			t.Fatal("ticket lost")
		}
		if err = ticket.Return(); err != nil {
			t.Fatal(err)
		}
		if _, live := ticket.Observe(); live || ticket.Return() != zws.ErrStale || r.Err != boom {
			t.Fatal("return must invalidate the ticket and preserve the copied result")
		}
		if !c.Retired() {
			t.Fatal("not retired")
		}
		if err = c.Reuse(role); err != nil {
			t.Fatal(err)
		}
		if _, ok = ticket.Observe(); ok {
			t.Fatal("stale ticket")
		}
		if o.Bytes() != nil {
			t.Fatal("stale output")
		}
	}
}

func TestCoreRevokeWaitsForSettlement(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		for _, observe := range []bool{false, true} {
			calls := 0
			var opts zws.Options
			if observe {
				opts.OnClose = func(c *zws.Conn, err error) {
					calls++
					if err != zws.ErrDeadline || !c.Retired() {
						t.Fatalf("close callback: cause %v, retired %t", err, c.Retired())
					}
				}
			}
			c := engine(t, role, opts)
			c.Revoke(zws.ErrDeadline)
			c.Revoke(zws.ErrAbnormal)
			if c.Phase() != zws.WsPhaseClosed || c.Err() != zws.ErrDeadline || calls != 0 {
				t.Fatal("revocation did not preserve its cause without callbacks")
			}
			if c.Retired() || c.Reuse(role) != zws.ErrTransition {
				t.Fatalf("role %v observer %t: reusable before close settlement", role, observe)
			}
			c.Abort(zws.ErrAbnormal)
			c.Abort(nil)
			if !c.Retired() || observe && calls != 1 || c.Reuse(role) != nil || c.Phase() != zws.WsPhaseOpen || c.Err() != nil {
				t.Fatalf("role %v observer %t: failed to settle once and reuse", role, observe)
			}
		}
	}
}

func TestCoreRetirementDuringFailedWrite(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		var c *zws.Conn
		returned, notified := false, false
		c = engine(t, role, zws.Options{
			OnComplete: func(ticket zws.Ticket) {
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				returned = true
				if c.Retired() || notified {
					t.Fatal("retired inside ticket completion before terminal notification")
				}
			},
			OnClose: func(c *zws.Conn, err error) {
				if !returned || !c.Retired() || err != zws.ErrAbnormal {
					t.Fatal("unexpected terminal notification")
				}
				notified = true
			},
		})
		if _, err := c.Send(zws.OpBinary, nil); err != nil {
			t.Fatal(err)
		}
		out, err := c.NextOutput()
		if err != nil {
			t.Fatal(err)
		}
		if err = out.Advance(0, zws.ErrAbnormal); err != nil || !notified {
			t.Fatalf("write settlement: notification %t, error %v", notified, err)
		}
	}
}

func TestCoreOutputControlWithCompleteProgress(t *testing.T) {
	for _, control := range []error{iox.ErrWouldBlock, iox.ErrMore,
		fmt.Errorf("provider: %w", iox.ErrWouldBlock), fmt.Errorf("provider: %w", iox.ErrMore),
		errors.Join(iox.ErrWouldBlock, iox.ErrMore)} {
		c := engine(t, zws.ServerRole, zws.Options{})
		ticket, _ := c.Send(zws.OpText, []byte("done bytes"))
		out, _ := c.NextOutput()
		if err := out.Advance(len(out.Bytes()), control); err != control {
			t.Fatal("lost control outcome", err)
		}
		result, ok := ticket.Observe()
		if !ok || result.Done || result.Written != len("done bytes") {
			t.Fatal("byte progress became completion", result)
		}
		if same, err := c.NextOutput(); err != nil || same != out || len(out.Bytes()) != 0 {
			t.Fatal("lost pending output", err)
		}
		if err := ticket.Return(); err != iox.ErrWouldBlock {
			t.Fatal("returned pending command", err)
		}
		if err := out.Advance(0, nil); err != nil {
			t.Fatal(err)
		}
		if result, ok = ticket.Observe(); !ok || !result.Done || result.Err != nil {
			t.Fatal(result)
		}
		_ = ticket.Return()
	}
}

func TestCoreOutputSettlement(t *testing.T) {
	c := engine(t, zws.ServerRole, zws.Options{})
	ticket, err := c.Send(zws.OpText, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Settle(4, nil); err != nil || string(out.Bytes()) != "llo" {
		t.Fatal("short write", err, out.Bytes())
	}
	cause := fmt.Errorf("writer stopped: %w", iox.ErrWouldBlock)
	if err := out.Settle(4, cause); err != zws.ErrTransition || c.Err() != nil {
		t.Fatal("invalid count", err, c.Err())
	}
	if err := out.Advance(1, cause); err != cause {
		t.Fatal("expected retry", err)
	}
	if r, ok := ticket.Observe(); !ok || r.Done || r.Written != 3 {
		t.Fatal("pending", r)
	}
	if err := out.Settle(2, cause); err != nil || c.Err() != cause {
		t.Fatal("final write", err, c.Err())
	}
	want := zws.Result{Done: true, Released: true, Written: 5, WireWritten: 7, Err: cause}
	if r, ok := ticket.Observe(); !ok || r != want {
		t.Fatalf("got %+v, want %+v", r, want)
	}
	if err := out.Settle(0, nil); err != zws.ErrStale {
		t.Fatal("second settlement", err)
	}
	if err := ticket.Return(); err != nil || !c.Retired() {
		t.Fatal("return", err)
	}
}

func TestCoreClientEntropyAdmission(t *testing.T) {
	ready := false
	c := engine(t, zws.ClientRole, zws.Options{Commands: 1, Mask: func() ([4]byte, error) {
		if !ready {
			return [4]byte{}, iox.ErrWouldBlock
		}
		return mask()
	}})
	if _, err := c.Send(zws.OpText, []byte("x")); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	ready = true
	ticket, err := c.Send(zws.OpText, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	flush(t, c)
	if err = ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestCorePingRoundTrip(t *testing.T) {
	got := ""
	a := engine(t, zws.ClientRole, zws.Options{
		Check: func(e zws.Event) error {
			checkBorrowCapacity(t, e.Chunk.Data)
			return nil
		},
		OnPong: func(_ *zws.Conn, p []byte) {
			checkBorrowCapacity(t, p)
			got = string(p)
		},
	})
	b := engine(t, zws.ServerRole, zws.Options{})
	payload := []byte("nonce and other bytes")
	ticket, err := a.Ping(payload[:5])
	if err != nil {
		t.Fatal(err)
	}
	feed(t, b, flush(t, a), 1)
	feed(t, a, flush(t, b), 1)
	if got != "nonce" {
		t.Fatal(got)
	}
	if err = ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestCorePeerCloseBeforeCommandCancellation(t *testing.T) {
	stop := errors.New("stop on peer close")
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		for _, abortAt := range []string{"peer", "ticket"} {
			for _, exposed := range []bool{false, true} {
				t.Run(fmt.Sprintf("%v/%s/exposed=%t", role, abortAt, exposed), func(t *testing.T) {
					var c *zws.Conn
					var held zws.Ticket
					var out zws.Output
					var original []byte
					var events string
					c = engine(t, role, zws.Options{
						OnPeerClose: func(c *zws.Conn, code uint16, reason []byte) {
							events += "P"
							checkBorrowCapacity(t, reason)
							if c.Phase() != zws.WsPhaseClosing || code != zws.CloseNormal || string(reason) != "bye" {
								t.Errorf("peer callback: phase=%v code=%d reason=%q", c.Phase(), code, reason)
							}
							if _, err := c.Send(zws.OpBinary, nil); err != zws.ErrClosed {
								t.Errorf("send inside peer callback: %v", err)
							}
							if abortAt == "peer" {
								c.Abort(stop)
							}
						},
						OnComplete: func(ticket zws.Ticket) {
							result, ok := ticket.Observe()
							if !ok || !result.Done {
								t.Fatalf("completion %v, live=%t", result, ok)
							}
							if exposed && ticket == held {
								events += "H"
								if result.Err != stop || result.Written != 1 {
									t.Errorf("exposed result %+v", result)
								}
							} else {
								events += "T"
								if result.Err != zws.ErrClosed || result.Written != 0 {
									t.Errorf("queued result %+v", result)
								}
								if abortAt == "ticket" {
									c.Abort(stop)
								}
							}
							if err := ticket.Return(); err != nil {
								t.Fatal(err)
							}
						},
						OnClose: func(_ *zws.Conn, err error) {
							events += "C"
							if err != stop {
								t.Errorf("terminal cause %v", err)
							}
						},
					})
					var err error
					if exposed {
						held, err = c.Send(zws.OpBinary, []byte{42})
						if err != nil {
							t.Fatal(err)
						}
						out, err = c.NextOutput()
						if err != nil {
							t.Fatal(err)
						}
						original = bytes.Clone(out.Bytes())
					}
					if _, err = c.Ping(nil); err != nil {
						t.Fatal(err)
					}
					masked := role == zws.ServerRole
					frame := wsframe(true, zws.OpClose, []byte{3, 232, 'b', 'y', 'e'}, masked)
					wire := append(frame, wsframe(true, zws.OpPing, nil, masked)...)
					if n, err := c.Input(wire, 100); n != len(frame) || err != stop {
						t.Fatalf("input consumed %d of %d, err=%v", n, len(frame), err)
					}
					if events != "PTC" {
						t.Errorf("callback order %q, want peer, ticket, terminal", events)
					}
					if exposed {
						if c.Retired() || !bytes.Equal(out.Bytes(), original) {
							t.Fatal("exposed frame lost custody")
						}
						if err := out.Advance(len(original), nil); err != nil || events != "PTCH" {
							t.Fatalf("late completion: %q, %v", events, err)
						}
					}
					if !c.Retired() {
						t.Fatal("outstanding ownership after all returns")
					}
				})
			}
		}
	}
}

func TestCoreControlCallbackAbort(t *testing.T) {
	stop := errors.New("callback abort")
	for _, role := range []struct {
		name string
		role zws.Role
	}{{"server", zws.ServerRole}, {"client", zws.ClientRole}} {
		for _, frame := range []struct {
			name    string
			opcode  uint8
			payload []byte
		}{
			{"pong", zws.OpPong, []byte("nonce")},
			{"empty-pong", zws.OpPong, nil},
			{"close", zws.OpClose, []byte{3, 232}},
			{"empty-close", zws.OpClose, nil},
		} {
			for _, suffix := range []string{"end", "next-frame"} {
				t.Run(role.name+"/"+frame.name+"/"+suffix, func(t *testing.T) {
					callbacks, closed, chunks := 0, 0, 0
					c := engine(t, role.role, zws.Options{
						OnPong: func(c *zws.Conn, _ []byte) { callbacks++; c.Abort(stop) },
						OnPeerClose: func(c *zws.Conn, _ uint16, _ []byte) {
							callbacks++
							c.Abort(stop)
						},
						OnChunk: func(*zws.Conn, zws.Chunk) { chunks++ },
						OnClose: func(_ *zws.Conn, err error) {
							closed++
							if err != stop {
								t.Errorf("close error = %v, want %v", err, stop)
							}
						},
					})
					masked := role.role == zws.ServerRole
					wire := wsframe(true, frame.opcode, frame.payload, masked)
					want := len(wire)
					if suffix == "next-frame" {
						wire = append(wire, wsframe(true, zws.OpText, []byte("unconsumed"), masked)...)
					}
					before := bytes.Clone(wire)
					if n, err := c.Input(wire, 100); n != want || err != stop {
						t.Errorf("Input = (%d, %v), want (%d, %v)", n, err, want, stop)
					}
					if c.Err() != stop || c.Phase() != zws.WsPhaseClosed || callbacks != 1 || closed != 1 || chunks != 0 {
						t.Errorf("error=%v phase=%v callbacks=%d closed=%d chunks=%d", c.Err(), c.Phase(), callbacks, closed, chunks)
					}
					if !bytes.Equal(wire, before) {
						t.Error("Input modified borrowed bytes")
					}
				})
			}
		}
	}
}

func TestCoreCloseDeadlineWake(t *testing.T) {
	ready := false
	c := engine(t, zws.ClientRole, zws.Options{
		Mask: func() ([4]byte, error) { return [4]byte{}, iox.ErrWouldBlock },
		Wake: func() { ready = true },
	})
	if err := c.Close(zws.CloseNormal, nil, time.Time{}); err != nil || !ready {
		t.Fatal("initial Close did not schedule output", err)
	}
	ready = false
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatal("expected to wait for mask entropy", err)
	}
	// Repeating the request cannot make the mask available.
	if err := c.Close(zws.CloseNormal, nil, time.Time{}); err != nil || ready {
		t.Fatal("unchanged Close rescheduled a blocked writer", err)
	}
	deadline := time.Unix(10, 0)
	c.SetDeadline(deadline)
	if !ready || !c.Deadline().Equal(deadline) {
		t.Fatal("first deadline did not wake the owner")
	}
	ready = false
	c.SetDeadline(deadline.Add(time.Second))
	if ready || !c.Deadline().Equal(deadline) {
		t.Fatal("replaced or rescheduled the first deadline")
	}
	c.Tick(deadline)
	if c.Err() != zws.ErrDeadline || !c.Retired() {
		t.Fatal("blocked Close did not expire", c.Err())
	}
}

func TestCoreCloseDeadlineDuringCompletion(t *testing.T) {
	first := time.Unix(10, 0)
	later := first.Add(time.Minute)
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		for _, supplied := range []time.Time{first, {}} {
			var c *zws.Conn
			completed := 0
			c = engine(t, role, zws.Options{OnComplete: func(ticket zws.Ticket) {
				completed++
				if c.Phase() != zws.WsPhaseClosing || !c.Deadline().Equal(supplied) {
					t.Errorf("during cancellation: phase %v, deadline %v, want %v", c.Phase(), c.Deadline(), supplied)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				if err := c.Close(zws.CloseNormal, nil, later); err != nil {
					t.Fatal(err)
				}
			}})
			if _, err := c.Send(zws.OpBinary, []byte("edit")); err != nil {
				t.Fatal(err)
			}
			if err := c.Close(zws.CloseNormal, nil, supplied); err != nil {
				t.Fatal(err)
			}
			want := supplied
			if want.IsZero() {
				want = later
			}
			if completed != 1 || !c.Deadline().Equal(want) {
				t.Fatalf("completed %d commands, deadline %v, want %v", completed, c.Deadline(), want)
			}
			c.Tick(want)
			if c.Err() != zws.ErrDeadline || !c.Retired() {
				t.Fatalf("at deadline: error %v, retired %t", c.Err(), c.Retired())
			}
		}
	}
}

func TestCoreCloseWaitsForBothWireAndEnd(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		closed := 0
		c := engine(t, role, zws.Options{OnClose: func(_ *zws.Conn, err error) {
			closed++
			if err != nil {
				t.Error(err)
			}
		}})
		deadline := time.Unix(10, 0)
		if err := c.Close(zws.CloseNormal, nil, deadline); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(zws.CloseNormal, nil, deadline.Add(time.Second)); err != nil || c.Deadline() != deadline {
			t.Fatal("deadline changed")
		}
		feed(t, c, wsframe(true, zws.OpClose, []byte{3, 232}, role == zws.ServerRole), 1)
		c.InputEnd()
		if closed != 0 || c.Phase() != zws.WsPhaseClosing {
			t.Fatal("closed before local result")
		}
		o, err := c.NextOutput()
		if err != nil || !o.End() {
			t.Fatal(err)
		}
		if err := o.Accept(); err != nil {
			t.Fatal(err)
		}
		// The Close frame is written, but the transport still owes EOF.
		if err := o.Advance(len(o.Bytes()), iox.ErrMore); err != iox.ErrMore {
			t.Fatal(err)
		}
		if next, err := c.NextOutput(); err != nil || next != o || len(next.Bytes()) != 0 || !next.End() || closed != 0 {
			t.Fatal("lost pending EOF", err, closed)
		}
		if err := o.Advance(0, nil); err != nil {
			t.Fatal(err)
		}
		if closed != 1 || !c.Retired() {
			t.Fatalf("close %d retired %t", closed, c.Retired())
		}
		c.Abort(zws.ErrAbnormal)
		if closed != 1 || c.Err() != nil {
			t.Fatal("changed clean result")
		}
	}
}

func TestCorePingWhileAwaitingPeerClose(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		for _, queued := range []bool{false, true} {
			ready := false
			c := engine(t, role, zws.Options{Wake: func() { ready = true }})
			ping := wsframe(true, zws.OpPing, []byte("pending"), role == zws.ServerRole)
			if queued {
				feed(t, c, ping, 1)
			}
			if err := c.Close(zws.CloseNormal, nil, time.Unix(10, 0)); err != nil {
				t.Fatal(err)
			}
			closeOutput, err := c.NextOutput()
			if err != nil || closeOutput.End() {
				t.Fatal("local Close must retain the control response path", err)
			}
			_ = closeOutput.Advance(len(closeOutput.Bytes()), nil)
			if !queued {
				feed(t, c, ping, 1)
			}
			pong, _, err := zws.ParseFrame(flush(t, c))
			if err != nil || pong.Opcode != zws.OpPong || string(pong.Payload) != "pending" {
				t.Fatalf("pong %+v error %v", pong, err)
			}
			// The writer consumed the previous wake and drained all output.
			ready = false
			if _, err = c.NextOutput(); err != iox.ErrWouldBlock {
				t.Fatalf("waiting for peer Close returned %v", err)
			}
			feed(t, c, wsframe(true, zws.OpClose, nil, role == zws.ServerRole), 1)
			if !ready {
				t.Fatal("peer Close enabled EOF without waking the writer")
			}
			c.InputEnd()
			end, err := c.NextOutput()
			if err != nil || !end.End() || len(end.Bytes()) != 0 || c.Retired() {
				t.Fatal("missing outstanding local EOF", err)
			}
			if err = end.Advance(0, iox.ErrWouldBlock); err != iox.ErrWouldBlock || c.Retired() {
				t.Fatal("blocked EOF became completion", err)
			}
			_ = end.Advance(0, nil)
			if !c.Retired() || c.Err() != nil {
				t.Fatal("close failed to retire", c.Err())
			}
		}
	}
}

func TestCoreCrossedPingAndClose(t *testing.T) {
	for _, roles := range []struct {
		name           string
		pinger, closer zws.Role
	}{{"client-ping", zws.ClientRole, zws.ServerRole}, {"server-ping", zws.ServerRole, zws.ClientRole}} {
		for _, replyFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reply-first=%t", roles.name, replyFirst), func(t *testing.T) {
				var events []string
				pinger := engine(t, roles.pinger, zws.Options{
					OnPeerClose: func(*zws.Conn, uint16, []byte) { events = append(events, "close") },
					OnPong:      func(_ *zws.Conn, p []byte) { events = append(events, string(p)) },
				})
				closer := engine(t, roles.closer, zws.Options{})
				ticket, err := pinger.Ping([]byte("marker"))
				if err != nil {
					t.Fatal(err)
				}
				ping := flush(t, pinger)
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				if err := closer.Close(zws.CloseNormal, nil, time.Time{}); err != nil {
					t.Fatal(err)
				}
				feed(t, pinger, flush(t, closer), 1)
				feed(t, closer, ping, 1)
				pong := flush(t, closer)
				reply, err := pinger.NextOutput()
				if err != nil || !reply.End() {
					t.Fatal("missing response Close with end", err)
				}
				replyBytes := flush(t, pinger)
				if replyFirst {
					feed(t, closer, replyBytes, 1)
					closer.InputEnd()
				}
				feed(t, pinger, pong, 1)
				if !replyFirst {
					feed(t, closer, replyBytes, 1)
					closer.InputEnd()
				}
				end, err := closer.NextOutput()
				if err != nil || !end.End() || len(end.Bytes()) != 0 {
					t.Fatal("missing EOF after Pong", err)
				}
				if err := end.Advance(0, nil); err != nil {
					t.Fatal(err)
				}
				pinger.InputEnd()
				if len(events) != 2 || events[0] != "close" || events[1] != "marker" ||
					!pinger.Retired() || !closer.Retired() || pinger.Err() != nil || closer.Err() != nil {
					t.Fatalf("events %q, endpoints %v / %v", events, pinger.Err(), closer.Err())
				}
			})
		}
	}
}

func TestCorePeerCloseEndsData(t *testing.T) {
	for _, role := range []zws.Role{zws.ClientRole, zws.ServerRole} {
		masked := role == zws.ServerRole
		for _, op := range []uint8{zws.OpText, zws.OpBinary, zws.OpContinuation, zws.OpClose} {
			c := engine(t, role, zws.Options{OnMessage: func(*zws.Conn, zws.Message) {
				t.Error("message after peer Close")
			}, AssemblyBytes: 16})
			feed(t, c, wsframe(true, zws.OpClose, nil, masked), 1)
			feed(t, c, wsframe(true, zws.OpPing, []byte("late"), masked), 1)
			out, err := c.NextOutput()
			if err != nil || !out.End() {
				t.Fatal("missing final response Close", err)
			}
			flush(t, c)
			if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
				t.Fatal("unexpected output after response Close", err)
			}
			if _, err := c.Input(wsframe(true, op, nil, masked), 8); err != zws.ErrProtocolViolation {
				t.Fatalf("role %d opcode %d: %v", role, op, err)
			}
		}
	}
}

func TestCorePeerCloseRetiresPendingPong(t *testing.T) {
	for _, role := range []struct {
		name string
		role zws.Role
	}{{"client", zws.ClientRole}, {"server", zws.ServerRole}} {
		for _, stage := range []string{"local-pending", "local-exposed", "local-sent", "pong-exposed", "peer-initiated"} {
			t.Run(role.name+"/"+stage, func(t *testing.T) {
				closes := 0
				c := engine(t, role.role, zws.Options{OnClose: func(_ *zws.Conn, err error) {
					closes++
					if err != nil {
						t.Error(err)
					}
				}})
				masked := role.role == zws.ServerRole
				var exposed zws.Output
				if stage == "pong-exposed" {
					feed(t, c, wsframe(true, zws.OpPing, []byte("first"), masked), 1)
					var err error
					exposed, err = c.NextOutput()
					if err != nil {
						t.Fatal(err)
					}
					if err = exposed.Accept(); err != nil {
						t.Fatal(err)
					}
				}
				if stage != "peer-initiated" {
					if err := c.Close(zws.CloseNormal, nil, time.Unix(10, 0)); err != nil {
						t.Fatal(err)
					}
				}
				switch stage {
				case "local-exposed":
					var err error
					exposed, err = c.NextOutput()
					if err != nil {
						t.Fatal(err)
					}
					if err = exposed.Accept(); err != nil {
						t.Fatal(err)
					}
				case "local-sent":
					flush(t, c)
				}
				before := bytes.Clone(exposed.Bytes())
				feed(t, c, wsframe(true, zws.OpPing, []byte("pending"), masked), 1)
				feed(t, c, wsframe(true, zws.OpClose, nil, masked), 1)
				if exposed != (zws.Output{}) {
					if !bytes.Equal(exposed.Bytes(), before) {
						t.Fatal("peer Close changed exposed output")
					}
					if err := exposed.Advance(len(before), nil); err != nil {
						t.Fatal(err)
					}
				}
				end, err := c.NextOutput()
				if err != nil || !end.End() {
					t.Fatal("missing final Close/EOF output", err)
				}
				if err = end.Advance(len(end.Bytes()), nil); err != nil {
					t.Fatal(err)
				}
				if out, err := c.NextOutput(); err != iox.ErrWouldBlock || out != (zws.Output{}) {
					t.Fatalf("output after local EOF: bytes=%x err=%v", out.Bytes(), err)
				}
				if closes != 0 || c.Retired() || c.Phase() != zws.WsPhaseClosing {
					t.Fatal("closed before peer EOF")
				}
				c.InputEnd()
				if closes != 1 || !c.Retired() || c.Err() != nil {
					t.Fatalf("closes=%d retired=%t err=%v", closes, c.Retired(), c.Err())
				}
			})
		}
	}
}

func TestCoreClosePriorityAbortAndEOF(t *testing.T) {
	c := engine(t, zws.ServerRole, zws.Options{})
	a, _ := c.Send(zws.OpText, []byte("first"))
	o, _ := c.NextOutput()
	_ = o.Accept()
	_ = o.Advance(1, nil)
	b, _ := c.Send(zws.OpText, []byte("queued"))
	suffix := append([]byte(nil), o.Bytes()...)
	feed(t, c, wsframe(true, zws.OpClose, nil, true), 1)
	if r, _ := b.Observe(); !r.Done || r.Err != zws.ErrClosed {
		t.Fatal(r)
	}
	_ = b.Return()
	if !bytes.Equal(suffix, o.Bytes()) {
		t.Fatal("close damaged active frame")
	}
	_ = o.Advance(len(o.Bytes()), nil)
	_ = a.Return()
	out, _ := c.NextOutput()
	if !out.End() {
		t.Fatal("close not prioritized")
	}
	deadline := time.Unix(2, 0)
	c.SetDeadline(deadline)
	c.Tick(deadline)
	if c.Err() != zws.ErrDeadline || c.Retired() {
		t.Fatal("deadline or lifetime")
	}
	_ = out.Advance(0, zws.ErrDeadline)
	if !c.Retired() {
		t.Fatal("not retired")
	}
	c = engine(t, zws.ServerRole, zws.Options{})
	c.InputEnd()
	if c.Err() != zws.ErrAbnormal {
		t.Fatal(c.Err())
	}
}

func TestCoreProvisionedAllocations(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		// Nine-byte chunks exercise a full word, a tail and a new mask phase.
		c := engine(t, role, zws.Options{ChunkBytes: 9})
		p := []byte("mask multiple chunks")
		input := wsframe(true, zws.OpText, p, role == zws.ServerRole)
		run := func() {
			if _, err := c.Input(input, 100); err != nil {
				panic(err)
			}
			cut := len(input) - len(p) + 3
			if _, err := c.InputPair(input[:cut], input[cut:], 100); err != nil {
				panic(err)
			}
			ticket, err := c.Send(zws.OpText, p)
			if err != nil {
				panic(err)
			}
			o, err := c.NextOutput()
			if err != nil {
				panic(err)
			}
			if err := o.Accept(); err != nil {
				panic(err)
			}
			if err := o.Advance(len(o.Bytes()), iox.ErrMore); err != iox.ErrMore {
				panic("lost pending output")
			}
			if err := o.Settle(0, nil); err != nil {
				panic(err)
			}
			if err := ticket.Return(); err != nil {
				panic(err)
			}
		}
		if first, reused := testalloc.Count(run); first != 0 || reused != 0 {
			t.Fatalf("role %v allocations on first use = %d, across %d reuses = %d", role, first, testalloc.Reuses, reused)
		}
	}
}

func BenchmarkCoreMessage(b *testing.B) {
	c := engine(b, zws.ServerRole, zws.Options{})
	wire := wsframe(true, zws.OpBinary, make([]byte, 256), true)
	p := make([]byte, 256)
	b.ReportAllocs()
	b.SetBytes(256)
	b.ResetTimer()
	for b.Loop() {
		if _, err := c.Input(wire, 100); err != nil {
			b.Fatal(err)
		}
		t, err := c.Send(zws.OpBinary, p)
		if err != nil {
			b.Fatal(err)
		}
		o, _ := c.NextOutput()
		_ = o.Accept()
		_ = o.Advance(len(o.Bytes()), nil)
		_ = t.Return()
	}
}

func FuzzCoreInput(f *testing.F) {
	f.Add([]byte{0x81, 1, 'a'}, uint8(0))
	f.Add([]byte{0x88, 0}, uint8(2))
	f.Fuzz(func(t *testing.T, p []byte, split uint8) {
		c := engine(t, zws.ClientRole, zws.Options{MaxMessage: 4096, SendBytes: 128, ChunkBytes: 16})
		for len(p) > 0 {
			n, err := c.Input(p[:min(len(p), int(split)+1)], 4)
			if n < 0 || n > len(p) {
				t.Fatal(n)
			}
			if failureCore(err) {
				break
			}
			if n == 0 {
				t.Fatal("no progress")
			}
			p = p[n:]
		}
		c.InputEnd()
	})
}
func failureCore(e error) bool { return e != nil && e != iox.ErrMore && e != iox.ErrWouldBlock }
