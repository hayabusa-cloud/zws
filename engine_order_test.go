// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zws"
)

func TestCommandOrderOnImmediateReuse(t *testing.T) {
	var c *zws.Conn
	var first, replacement zws.Ticket
	c = engine(t, zws.ServerRole, zws.Options{Commands: 3, OnComplete: func(done zws.Ticket) {
		if done == first {
			if err := done.Return(); err != nil {
				t.Fatal(err)
			}
			var err error
			replacement, err = c.Send(zws.OpBinary, []byte("D"))
			if err != nil {
				t.Fatal(err)
			}
		}
	}})
	first, err := c.Send(zws.OpBinary, []byte("A"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.Ping([]byte("B"))
	if err != nil {
		t.Fatal(err)
	}
	third, err := c.Send(zws.OpBinary, []byte("C"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.NextOutput()
	if err != nil || !bytes.Equal(out.Bytes(), wsframe(true, zws.OpBinary, []byte("A"), false)) {
		t.Fatalf("first output %x, %v", out.Bytes(), err)
	}
	if err := out.Advance(1, iox.ErrWouldBlock); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	feed(t, c, wsframe(true, zws.OpPing, []byte("?"), true), 2)
	if same, err := c.NextOutput(); err != nil || same != out {
		t.Fatalf("pending output changed, %v", err)
	}
	if err := out.Advance(len(out.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	if first.Return() != zws.ErrStale || replacement == (zws.Ticket{}) {
		t.Fatal("slot did not change generation")
	}
	if _, err := c.Send(zws.OpBinary, nil); err != iox.ErrWouldBlock {
		t.Fatalf("full queue returned %v", err)
	}
	for _, want := range [][]byte{
		wsframe(true, zws.OpPong, []byte("?"), false),
		wsframe(true, zws.OpPing, []byte("B"), false),
		wsframe(true, zws.OpBinary, []byte("C"), false),
		wsframe(true, zws.OpBinary, []byte("D"), false),
	} {
		if got := flush(t, c); !bytes.Equal(got, want) {
			t.Fatalf("output %x, want %x", got, want)
		}
	}
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("completed tickets still produced output, %v", err)
	}
	for _, ticket := range []zws.Ticket{third, replacement, second} {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCommandCancellationAfterReuse(t *testing.T) {
	var completed []zws.Ticket
	c := engine(t, zws.ServerRole, zws.Options{Commands: 3, OnComplete: func(done zws.Ticket) {
		completed = append(completed, done)
	}})
	send := func() zws.Ticket {
		t.Helper()
		ticket, err := c.Send(zws.OpBinary, nil)
		if err != nil {
			t.Fatal(err)
		}
		return ticket
	}
	first, exposed, older := send(), send(), send()
	flush(t, c)
	if err := first.Return(); err != nil {
		t.Fatal(err)
	}
	newer := send()
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(zws.CloseNormal, nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
	// Cancellation visits physical slots. The currently exposed frame
	// still belongs to the transport, even after the other two complete.
	if len(completed) != 3 || completed[0] != first || completed[1] != newer || completed[2] != older {
		t.Fatalf("cancellation order %v", completed)
	}
	if err := out.Advance(len(out.Bytes()), nil); err != nil || len(completed) != 4 || completed[3] != exposed {
		t.Fatalf("exposed completion %v, %v", completed, err)
	}
	flush(t, c)
	if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
		t.Fatalf("unexpected output after close, %v", err)
	}
	c.Abort(nil)
	for _, ticket := range completed[1:] {
		if err := ticket.Return(); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Reuse(zws.ServerRole); err != nil {
		t.Fatal(err)
	}
	last := send()
	flush(t, c)
	if err := last.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestAbortDuringCancellation(t *testing.T) {
	for _, operation := range []string{"close", "peer", "abort", "revoke"} {
		t.Run(operation, func(t *testing.T) {
			const count = 128
			var c *zws.Conn
			var tickets [count]zws.Ticket
			var inCallback bool
			var completed, closed int
			want := zws.ErrDeadline
			if operation == "abort" || operation == "revoke" {
				want = zws.ErrAbnormal
			}
			c = engine(t, zws.ServerRole, zws.Options{
				Commands: count, SendBytes: 1,
				OnComplete: func(ticket zws.Ticket) {
					if inCallback || completed == count || ticket != tickets[completed] {
						t.Fatalf("nested or out-of-order cancellation after %d returns", completed)
					}
					inCallback = true
					if r, ok := ticket.Observe(); !ok || !r.Done || r.Err != zws.ErrClosed || r.WireWritten != 0 {
						t.Fatalf("canceled ticket %+v, live=%t", r, ok)
					}
					c.Abort(zws.ErrDeadline)
					c.Abort(nil)
					if c.Phase() != zws.WsPhaseClosed || c.Err() != want || c.Retired() {
						t.Fatalf("phase %v, cause %v, retired %t", c.Phase(), c.Err(), c.Retired())
					}
					if err := ticket.Return(); err != nil {
						t.Fatal(err)
					}
					completed++
					inCallback = false
				},
				OnClose: func(c *zws.Conn, err error) {
					closed++
					if inCallback || completed != count || err != want || !c.Retired() {
						t.Fatalf("close after %d returns, cause %v, retired %t", completed, err, c.Retired())
					}
					c.Abort(nil)
				},
			})
			for i := range tickets {
				var err error
				if tickets[i], err = c.Send(zws.OpBinary, nil); err != nil {
					t.Fatal(err)
				}
			}
			switch operation {
			case "close":
				if err := c.Close(zws.CloseNormal, nil, time.Time{}); err != nil {
					t.Fatal(err)
				}
			case "peer":
				frame := wsframe(true, zws.OpClose, nil, true)
				if n, err := c.Input(frame, 100); n != len(frame) || err != want {
					t.Fatalf("peer close consumed %d of %d, cause %v", n, len(frame), err)
				}
			case "abort":
				c.Abort(nil)
			case "revoke":
				c.Revoke(nil)
				if completed != 0 || closed != 0 || c.Retired() {
					t.Fatal("revocation ran callbacks or retired the connection")
				}
				c.Abort(zws.ErrDeadline)
			}
			if closed != 1 || tickets[0].Return() != zws.ErrStale {
				t.Fatalf("close notifications %d, expected all tickets returned", closed)
			}
			if err := c.Reuse(zws.ServerRole); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// The last representable link and the empty queue must remain distinct.
func TestCommandQueueCapacity(t *testing.T) {
	const capacity = 1<<16 - 1
	var last zws.Ticket
	c := engine(t, zws.ServerRole, zws.Options{Commands: capacity, SendBytes: 1,
		OnComplete: func(ticket zws.Ticket) {
			if ticket == last {
				return
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		},
	})
	for i := range capacity {
		var err error
		if last, err = c.Send(zws.OpBinary, []byte{byte(i)}); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if err := last.Return(); err != iox.ErrWouldBlock {
		t.Fatalf("pending return: %v", err)
	}
	if _, err := c.Ping(nil); err != iox.ErrWouldBlock {
		t.Fatalf("full queue returned %v", err)
	}
	for i := range capacity {
		out, err := c.NextOutput()
		if err != nil || len(out.Bytes()) != 3 || out.Bytes()[2] != byte(i) {
			t.Fatalf("output %d: %x, %v", i, out.Bytes(), err)
		}
		if err := out.Advance(3, nil); err != nil {
			t.Fatal(err)
		}
	}
	c.Abort(nil)
	if c.Retired() || c.Reuse(zws.ServerRole) != zws.ErrTransition {
		t.Fatal("last ticket still owns its slot")
	}
	if err := last.Return(); err != nil || !c.Retired() {
		t.Fatalf("last return: %v, retired %t", err, c.Retired())
	}
	if err := c.Reuse(zws.ServerRole); err != nil {
		t.Fatal(err)
	}
	stale := last
	var err error
	last, err = c.Ping(nil)
	if err != nil {
		t.Fatal(err)
	}
	c.Abort(nil)
	if err := stale.Return(); err != zws.ErrStale || c.Retired() {
		t.Fatalf("stale return: %v, retired %t", err, c.Retired())
	}
	if err := last.Return(); err != nil || !c.Retired() {
		t.Fatalf("ping return: %v, retired %t", err, c.Retired())
	}
}

func BenchmarkRetired(b *testing.B) {
	for _, slots := range []int{8, 256, 65535} {
		var last zws.Ticket
		c := engine(b, zws.ServerRole, zws.Options{Commands: slots, SendBytes: 1,
			OnComplete: func(ticket zws.Ticket) {
				if ticket == last {
					return
				}
				if err := ticket.Return(); err != nil {
					b.Fatal(err)
				}
			},
		})
		for range slots {
			var err error
			if last, err = c.Ping(nil); err != nil {
				b.Fatal(err)
			}
		}
		c.Abort(nil)
		check := func(b *testing.B, want bool) {
			b.ReportAllocs()
			for b.Loop() {
				if got := c.Retired(); got != want {
					b.Fatalf("retired %t, want %t", got, want)
				}
			}
		}
		b.Run("held-"+strconv.Itoa(slots), func(b *testing.B) { check(b, false) })
		if err := last.Return(); err != nil {
			b.Fatal(err)
		}
		b.Run("empty-"+strconv.Itoa(slots), func(b *testing.B) { check(b, true) })
	}
}

func BenchmarkCommandQueue(b *testing.B) {
	b.Run("idle-256", func(b *testing.B) {
		c := engine(b, zws.ServerRole, zws.Options{Commands: 256, SendBytes: 1})
		b.ReportAllocs()
		for b.Loop() {
			if _, err := c.NextOutput(); err != iox.ErrWouldBlock {
				b.Fatal(err)
			}
		}
	})
	for _, tc := range []struct {
		name        string
		depth, held int
	}{
		{"burst-8", 8, 0},
		{"burst-256", 256, 0},
		{"held-255", 1, 255},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := engine(b, zws.ServerRole, zws.Options{Commands: tc.depth + tc.held, SendBytes: 1})
			payload := []byte{1}
			held := make([]zws.Ticket, tc.held)
			for i := range held {
				ticket, err := c.Send(zws.OpBinary, payload)
				if err != nil {
					b.Fatal(err)
				}
				flush(b, c)
				held[i] = ticket
			}
			tickets := make([]zws.Ticket, tc.depth)
			b.ReportAllocs()
			b.SetBytes(int64(tc.depth))
			for b.Loop() {
				for i := range tickets {
					ticket, err := c.Send(zws.OpBinary, payload)
					if err != nil {
						b.Fatal(err)
					}
					tickets[i] = ticket
				}
				for _, ticket := range tickets {
					out, err := c.NextOutput()
					if err != nil {
						b.Fatal(err)
					}
					if err := out.Advance(len(out.Bytes()), nil); err != nil {
						b.Fatal(err)
					}
					if err := ticket.Return(); err != nil {
						b.Fatal(err)
					}
				}
			}
			for _, ticket := range held {
				if err := ticket.Return(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
