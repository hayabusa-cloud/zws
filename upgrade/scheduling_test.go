// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package upgrade_test

import (
	"net"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/upgrade"
)

// With just one spare reservation, an earlier output visit must wait until
// another session returns its input loan later in the same driver turn.
func TestLoanReturnWakesBlockedOutput(t *testing.T) {
	p := policyFor(t, budget(2, 2))
	var a, b upgrade.Session
	var chunks int
	var done bool
	rt, _, addr := server(t, upgrade.Options{Sessions: 2, Quantum: 1, Accept: accept, Policy: p, Check: p.Check,
		OnOpen: func(s upgrade.Session) {
			if !a.Valid() {
				a = s
			} else {
				b = s
			}
		},
		Core: zws.Options{ChunkBytes: 1, OnChunk: func(c *zws.Conn, chunk zws.Chunk) {
			chunks++
			if chunks == 1 {
				if _, err := b.Send(zws.OpBinary, chunk.Data); err != nil {
					t.Fatal(err)
				}
			}
		}, OnComplete: func(tk zws.Ticket) {
			r, _ := tk.Observe()
			if r.Err != nil || tk.Return() != nil {
				t.Fatal(r)
			}
			done = true
		}},
	})
	first := dial(t, addr)
	write(t, first, request)
	pollNative(t, func() bool { return a.Valid() }, rt)
	read(t, first, response)
	second := dial(t, addr)
	write(t, second, request)
	pollNative(t, func() bool { return b.Valid() }, rt)
	read(t, second, response)

	var held []urex.Reservation
	for {
		charge, err := p.Reserve(a.Endpoint(), urex.Resources{})
		if err == iox.ErrWouldBlock {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, charge)
	}
	if err := held[0].Return(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, c := range held[1:] {
			_ = c.Return()
		}
	}()
	write(t, first, frame(zws.OpText, "ab"))
	pollNative(t, func() bool { return chunks == 2 }, rt)
	pollNative(t, func() bool { return done }, rt)
	read(t, second, "\x82\x01a")
}

// Each completion queues another message for the same connection. With one
// record available, every waiting writer must get a turn before a refill.
func TestSharedRecordOrder(t *testing.T) {
	const n, rounds = 3, 4
	policy := policyFor(t, budget(n, 1))
	var peers [n]*net.TCPConn
	var sessions [n]upgrade.Session
	var tickets [n]zws.Ticket
	var writes, order [n]int
	var opened, total int
	send := func(i int) {
		tk, e := sessions[i].Send(zws.OpBinary, []byte{byte(i)})
		if e != nil {
			t.Fatal(e)
		}
		tickets[i] = tk
	}
	rt, _, addr := server(t, upgrade.Options{Sessions: n, Accept: accept, Policy: policy, Check: policy.Check,
		OnOpen: func(s upgrade.Session) {
			sessions[opened] = s
			opened++
		},
		Core: zws.Options{Commands: 1, OnComplete: func(tk zws.Ticket) {
			r, ok := tk.Observe()
			if !ok || r.Err != nil || r.Written != 1 || tk.Return() != nil {
				t.Fatal("send", r)
			}
			for i, expected := range tickets {
				if tk != expected {
					continue
				}
				if total < n {
					order[total] = i
				} else if i != order[total%n] {
					t.Fatalf("writer %d overtook writer %d", i, order[total%n])
				}
				writes[i]++
				total++
				if writes[i] < rounds {
					send(i)
				}
				return
			}
			t.Fatal("unknown ticket")
		}},
	})
	for i := range n {
		c := dial(t, addr)
		peers[i] = c
		write(t, c, request)
		pollNative(t, func() bool { return opened == i+1 }, rt)
		read(t, c, response)
	}
	for i := range n {
		send(i)
	}
	for round := 1; round <= rounds; round++ {
		pollNative(t, func() bool { return total == round*n }, rt)
		for i, count := range writes {
			if count != round {
				t.Fatalf("after %d completions, writes per connection %v", total, writes)
			}
			read(t, peers[i], string([]byte{0x82, 1, byte(i)}))
		}
	}
}

// A new handshake shares the record budget with established sessions. A
// waiting write keeps its place until it succeeds or its session withdraws.
func TestOpeningBehindWriter(t *testing.T) {
	for _, action := range []string{"send", "abort"} {
		t.Run(action, func(t *testing.T) {
			p := policyFor(t, budget(2, 1))
			var first upgrade.Session
			var attempts, opens int
			var completed bool
			rt, b, addr := server(t, upgrade.Options{
				Sessions: 2, Policy: p, Check: p.Check,
				Accept: func(e urex.Endpoint, r upgrade.Request) (string, error) {
					attempts++
					return accept(e, r)
				},
				OnOpen: func(s upgrade.Session) {
					opens++
					if opens == 1 {
						first = s
					} else if !completed {
						t.Error("new opening overtook the waiting write")
					}
				},
				Core: zws.Options{OnComplete: func(tk zws.Ticket) {
					r, ok := tk.Observe()
					if !ok || completed || tk.Return() != nil {
						t.Fatal("unexpected completion", r)
					}
					if action == "send" && (r.Err != nil || r.Written != 1) ||
						action == "abort" && (r.Err != zws.ErrAbnormal || r.WireWritten != 0) {
						t.Fatal(r)
					}
					completed = true
				}},
			})
			a := dial(t, addr)
			write(t, a, request)
			pollNative(t, func() bool { return first.Valid() }, rt)
			read(t, a, response)
			held, err := p.Reserve(first.Endpoint(), urex.Resources{Records: 1})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := first.Send(zws.OpText, []byte("a")); err != nil {
				t.Fatal(err)
			}
			tick(t, rt)
			c := dial(t, addr)
			write(t, c, request)
			pollNative(t, func() bool { return attempts == 2 }, rt)
			if completed || opens != 1 {
				t.Fatal(completed, opens)
			}
			if action == "abort" {
				first.Core().Abort(zws.ErrAbnormal)
			}
			if err := held.Return(); err != nil {
				t.Fatal(err)
			}
			b.Wake()
			pollNative(t, func() bool { return opens == 2 && completed }, rt)
			if attempts != 2 {
				t.Fatal("authorization repeated", attempts)
			}
			if action == "send" {
				read(t, a, "\x81\x01a")
			}
			read(t, c, response)
		})
	}
}
