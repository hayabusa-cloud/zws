// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package upgrade_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/internal/testalloc"
	"code.hybscloud.com/zws/upgrade"
)

func TestOptions(t *testing.T) {
	for _, o := range []upgrade.Options{
		{Sessions: -1}, {HeaderBytes: -1}, {Quantum: -1}, {CloseTimeout: -1}, {OpenTimeout: -1},
		{Core: zws.Options{Commands: -1}}, {Check: func(urex.Endpoint, urex.Frontier) error { return nil }},
	} {
		if _, err := upgrade.New(o); err != zws.ErrOptions {
			t.Fatal(err)
		}
	}
	b, err := upgrade.New(upgrade.Options{})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := b.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.Configure(cfg); err != zws.ErrOptions {
		t.Fatal(err)
	}
	if _, ok := b.Session(nil); ok {
		t.Fatal("unpublished session")
	}
	b.Middleware()
	defer func() {
		if recover() == nil {
			t.Error("second mount")
		}
	}()
	b.Middleware()
}

func TestRejectedOpening(t *testing.T) {
	denied := errors.New("access denied")
	busy := errors.Join(denied, iox.ErrWouldBlock)
	for _, tc := range []struct {
		name, wire, status string
		opts               upgrade.Options
		cause              error
	}{
		{"invalid", "GET / HTTP/1.1\r\n\r\n", "400", upgrade.Options{}, upgrade.ErrOpening},
		{"unconfigured", request, "403", upgrade.Options{}, upgrade.ErrOpening},
		{"refused", request, "403", upgrade.Options{Accept: func(urex.Endpoint, upgrade.Request) (string, error) { return "", denied }}, denied},
		{"busy", request, "403", upgrade.Options{Accept: func(urex.Endpoint, upgrade.Request) (string, error) { return "", busy }}, busy},
		{"badSelection", request, "400", upgrade.Options{Accept: func(urex.Endpoint, upgrade.Request) (string, error) { return "other", nil }}, upgrade.ErrOpening},
		{"oversize", request, "431", upgrade.Options{HeaderBytes: 32}, upgrade.ErrOpening},
		{"version", strings.Replace(request, "Version: 13", "Version: 12", 1), "400", upgrade.Options{Accept: accept}, upgrade.ErrOpening},
		{"short", "GET /", "", upgrade.Options{}, upgrade.ErrOpening},
		{"timeout", "GET /", "", upgrade.Options{OpenTimeout: 20 * time.Millisecond}, zws.ErrDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failure error
			o := tc.opts
			policy := allow(t)
			o.Policy, o.Check = policy, policy.Check
			o.OnOpen = func(upgrade.Session) { t.Fatal("published failed opening") }
			o.OnOpenError = func(_ urex.Endpoint, err error) {
				if failure != nil {
					t.Fatal("duplicate error")
				}
				failure = err
			}
			rt, _, addr := server(t, o)
			c := dial(t, addr)
			write(t, c, tc.wire)
			if tc.name == "short" {
				_ = c.CloseWrite()
			}
			pollNative(t, func() bool { return failure != nil && policy.Stats().Residents == 0 }, rt)
			if failure != tc.cause {
				t.Fatal(failure)
			}
			if tc.status != "" {
				read(t, c, "HTTP/1.1 "+tc.status)
				p, err := io.ReadAll(c)
				if err != nil || !strings.HasSuffix(string(p), "\r\n\r\n") {
					t.Fatal(string(p), err)
				}
			}
		})
	}
}

const forbidden = "HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"

func TestPolicyDenialAfterRefusal(t *testing.T) {
	denied := errors.Join(errors.New("access denied"), iox.ErrWouldBlock)
	var released bool
	opts := budget(1, 1)
	opts.Observations = 16
	opts.Rules = []urex.PolicyRule[struct{}]{{
		At:    urex.ResumeFrontier,
		Check: func(urex.PolicyView[struct{}]) bool { return !released },
	}}
	p := policyFor(t, opts)
	var cause error
	var decisions, callbacks int
	rt, _, addr := server(t, upgrade.Options{
		Policy: p,
		Check: func(e urex.Endpoint, at urex.Frontier) error {
			// Deny the driver's first resume after the transport releases the 403.
			released = p.Stats().ReleasedBlocks != 0
			return p.Check(e, at)
		},
		Accept: func(urex.Endpoint, upgrade.Request) (string, error) {
			decisions++
			return "", denied
		},
		OnOpen: func(upgrade.Session) { t.Fatal("published refused opening") },
		OnOpenError: func(_ urex.Endpoint, err error) {
			callbacks++
			cause = err
		},
	})
	c := dial(t, addr)
	write(t, c, request)
	pollNative(t, func() bool { return callbacks != 0 && p.Stats().Residents == 0 }, rt)
	read(t, c, forbidden)
	if decisions != 1 || callbacks != 1 || cause != urex.ErrPolicyGuard {
		t.Fatalf("decisions %d, callbacks %d, cause %v", decisions, callbacks, cause)
	}
	if used := p.Stats().Used; used != (urex.Resources{}) {
		t.Fatalf("resources after refusal %+v", used)
	}
}

func allow(t *testing.T) *urex.Policy[struct{}] {
	return guarded(t, urex.ResumeFrontier, func(urex.PolicyView[struct{}]) bool { return true })
}

func guarded(t *testing.T, at urex.Frontier, check func(urex.PolicyView[struct{}]) bool) *urex.Policy[struct{}] {
	t.Helper()
	o := budget(1, 1)
	o.Rules = []urex.PolicyRule[struct{}]{{At: at, Check: check}}
	return policyFor(t, o)
}

func TestOpeningPressure(t *testing.T) {
	for _, action := range []string{"resume", "deny", "expire", "stop", "eof"} {
		t.Run(action, func(t *testing.T) {
			var e urex.Endpoint
			allowed := true
			p := guarded(t, urex.DeliveryFrontier|urex.ResumeFrontier, func(v urex.PolicyView[struct{}]) bool {
				e = v.Endpoint
				return allowed
			})
			attempts, opens, messages := 0, 0, 0
			var failure error
			o := upgrade.Options{Policy: p, Check: p.Check,
				Accept: func(e urex.Endpoint, r upgrade.Request) (string, error) { attempts++; return accept(e, r) },
				OnOpen: func(upgrade.Session) { opens++ },
				OnOpenError: func(_ urex.Endpoint, err error) {
					if failure != nil {
						t.Fatal("duplicate error")
					}
					failure = err
				},
				Core: zws.Options{OnChunk: func(*zws.Conn, zws.Chunk) { messages++ }},
			}
			if action == "expire" || action == "eof" {
				o.OpenTimeout = 100 * time.Millisecond
			}
			rt, b, addr := server(t, o)
			c := dial(t, addr)
			write(t, c, request[:5])
			pollNative(t, func() bool { return e != (urex.Endpoint{}) }, rt)
			block, err := p.Reserve(e, urex.Resources{Records: 1})
			if err != nil {
				t.Fatal(err)
			}
			tail := request[5:]
			if action != "eof" {
				tail += frame(zws.OpText, "a")
			}
			write(t, c, tail)
			pollNative(t, func() bool { return attempts == 1 }, rt)
			for range 4 {
				b.Wake()
				tick(t, rt)
			}
			if attempts != 1 || opens != 0 || messages != 0 || failure != nil {
				t.Fatal(attempts, opens, messages, failure)
			}
			switch action {
			case "expire":
				pollNative(t, func() bool { return failure != nil }, rt)
				if failure != zws.ErrDeadline {
					t.Fatal(failure)
				}
			case "eof":
				// No frame suffix holds the input loan. The peer can end
				// input while the 101 still waits for its first record.
				if err := c.CloseWrite(); err != nil {
					t.Fatal(err)
				}
				pollNative(t, func() bool { return failure != nil }, rt)
				if failure != zws.ErrAbnormal {
					t.Error(failure)
				}
			}
			if err = block.Return(); err != nil {
				t.Fatal(err)
			}
			allowed = action != "deny"
			b.Wake()
			switch action {
			case "resume":
				pollNative(t, func() bool { return messages == 1 }, rt)
				read(t, c, response)
				if opens != 1 || failure != nil {
					t.Fatal(opens, failure)
				}
			case "deny":
				pollNative(t, func() bool { return failure != nil }, rt)
				if failure != urex.ErrPolicyGuard {
					t.Fatal(failure)
				}
			case "stop":
				if err = rt.Shutdown(); err != nil {
					t.Fatal(err)
				}
				if failure == nil {
					t.Fatal("lost stop")
				}
			}
			if attempts != 1 || action != "resume" && (opens != 0 || messages != 0) {
				t.Fatal(attempts, opens, messages)
			}
		})
	}
}

func tick(t *testing.T, r *urex.Runtime) {
	t.Helper()
	if err := r.Poll(); err != nil && err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
}

func TestSendGuard(t *testing.T) {
	p := guarded(t, urex.SendFrontier, func(urex.PolicyView[struct{}]) bool { return false })
	var failure error
	rt, _, addr := server(t, upgrade.Options{Policy: p, Check: p.Check, Accept: accept,
		OnOpen:      func(upgrade.Session) { t.Fatal("publication on refused send") },
		OnOpenError: func(_ urex.Endpoint, err error) { failure = err },
	})
	write(t, dial(t, addr), request)
	pollNative(t, func() bool { return failure != nil && p.Stats().Residents == 0 }, rt)
	if failure != urex.ErrPolicyGuard || p.Stats().Used != (urex.Resources{}) {
		t.Fatal(failure, p.Stats())
	}
}

func TestRetireSplitWrite(t *testing.T) {
	// The four-byte frame header pushes the last four payload bytes
	// into a second record. Each case writes exactly the first record.
	const record = 8192
	wrapped := errors.Join(urex.ErrPolicyGuard, iox.ErrMore)
	for _, stop := range []string{"revoke", "wrapped", "disconnect"} {
		t.Run(stop, func(t *testing.T) {
			var conn urex.Conn
			var released, revokeAt uint64
			opts := budget(1, 1)
			opts.Observations = 16
			opts.Initialize = func(_ *struct{}, a urex.Admission) error {
				conn = a.Conn
				return nil
			}
			opts.Rules = []urex.PolicyRule[struct{}]{{
				At:    urex.ResumeFrontier,
				Check: func(urex.PolicyView[struct{}]) bool { return revokeAt == 0 || released < revokeAt },
			}}
			policy := policyFor(t, opts)
			check := func(e urex.Endpoint, at urex.Frontier) error {
				released = policy.Stats().ReleasedBlocks
				err := policy.Check(e, at)
				if stop == "wrapped" && err == urex.ErrPolicyGuard {
					return wrapped
				}
				return err
			}
			var session upgrade.Session
			var closed error
			var completed, closes int
			rt, _, addr := server(t, upgrade.Options{Accept: accept, Policy: policy, Check: check,
				OnOpen: func(s upgrade.Session) { session = s },
				Core: zws.Options{
					Commands:   2,
					OnComplete: func(zws.Ticket) { completed++ },
					OnClose: func(_ *zws.Conn, err error) {
						closed = err
						closes++
					},
				},
			})
			c := dial(t, addr)
			write(t, c, request)
			pollNative(t, func() bool { return session.Valid() }, rt)
			read(t, c, response)
			first, err := session.Send(zws.OpBinary, make([]byte, record))
			if err != nil {
				t.Fatal(err)
			}
			queued, err := session.Send(zws.OpText, []byte("next"))
			if err != nil {
				t.Fatal(err)
			}
			wantErr := urex.ErrPolicyGuard
			if stop != "disconnect" {
				// Deny collection once the first record has succeeded.
				revokeAt = policy.Stats().ReleasedBlocks + 1
				if stop == "wrapped" {
					wantErr = wrapped
				}
			} else {
				// Close after admission of the suffix, before the next pump.
				wantErr = urex.ErrClosed
				pollNative(t, func() bool {
					r, ok := first.Observe()
					return ok && !r.Done && r.WireWritten == record && policy.Stats().Used.Receipts == 1
				}, rt)
				if err := rt.Close(conn); err != nil {
					t.Fatal(err)
				}
			}
			pollNative(t, func() bool { return completed == 2 && policy.Stats().Residents == 0 }, rt)
			if wire, err := io.ReadAll(c); err != nil || len(wire) != record {
				t.Fatalf("peer read %d bytes, %v", len(wire), err)
			}
			want := zws.Result{Done: true, Released: true, WireWritten: record, Written: record - 4, Err: wantErr}
			if got, ok := first.Observe(); !ok || got != want {
				t.Errorf("split write %+v, live %v, want %+v", got, ok, want)
			}
			if got, ok := queued.Observe(); !ok || got != (zws.Result{Done: true, Released: true, Err: zws.ErrClosed}) {
				t.Errorf("queued write %+v, live %v", got, ok)
			}
			if closes != 1 || closed != zws.ErrAbnormal || session.Valid() || policy.Stats().Used != (urex.Resources{}) {
				t.Errorf("closes %d, cause %v, valid %v, resources %+v", closes, closed, session.Valid(), policy.Stats().Used)
			}
			if first.Return() != nil || queued.Return() != nil {
				t.Fatal("ticket return")
			}
		})
	}
}

func TestRetainedTicket(t *testing.T) {
	p := allow(t)
	var ticket zws.Ticket
	var completed, closed bool
	var rejected int
	var refusal urex.Endpoint
	var current upgrade.Session
	var rt *urex.Runtime
	var earlyClose bool
	var conn urex.Conn
	// A second owner service can close the newly admitted transport
	// before the upgrade driver's first visit.
	closer, err := urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stopping bool) urex.DriverState {
		if !stopping && earlyClose {
			earlyClose = false
			if err := rt.Close(conn); err != nil {
				t.Fatal(err)
			}
		}
		return urex.DriverState{Retired: stopping}
	}})
	if err != nil {
		t.Fatal(err)
	}
	capture := urex.AcceptMiddleware(func(next urex.Handler) func(context.Context, urex.Conn, urex.Listener) {
		return func(ctx context.Context, c urex.Conn, l urex.Listener) {
			conn = c
			if earlyClose {
				_ = closer.Wake()
			}
			next.HandleAccept(ctx, c, l)
		}
	})
	rt, _, addr := server(t, upgrade.Options{Accept: accept, Policy: p, Check: p.Check,
		OnOpen: func(s upgrade.Session) { current = s },
		OnOpenError: func(e urex.Endpoint, err error) {
			if err != zws.ErrClosed || e == (urex.Endpoint{}) || e == refusal {
				t.Error("invalid or duplicate refusal", e, err)
			}
			refusal = e
			rejected++
		},
		Core: zws.Options{OnComplete: func(tk zws.Ticket) { completed = true; ticket = tk },
			OnClose: func(_ *zws.Conn, e error) { closed = e == zws.ErrAbnormal }},
	}, capture, closer.Middleware())
	c := dial(t, addr)
	write(t, c, request)
	pollNative(t, func() bool { return current.Valid() }, rt)
	first := current
	if _, err := first.Send(zws.OpText, []byte("one")); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return completed }, rt)
	read(t, c, response+"\x81\x03one")
	_ = c.Close()
	pollNative(t, func() bool { return closed && p.Stats().Residents == 0 }, rt)
	if first.Valid() {
		t.Fatal("live after disconnect")
	}
	second := dial(t, addr)
	pollNative(t, func() bool { return rejected == 1 && p.Stats().Residents == 0 }, rt)
	_ = second.Close()
	earlyClose = true
	third := dial(t, addr)
	pollNative(t, func() bool { return !earlyClose && p.Stats().Residents == 0 }, rt)
	_ = third.Close()
	if rejected != 2 {
		t.Errorf("two rejected admissions, got %d notifications", rejected)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
	tick(t, rt)
	write(t, dial(t, addr), request)
	pollNative(t, func() bool { return current.Valid() }, rt)
	if first.Valid() {
		t.Fatal("old handle revived")
	}
	if _, ok := ticket.Observe(); ok {
		t.Fatal("stale ticket")
	}
}

func TestNativeSendAllocations(t *testing.T) {
	var session upgrade.Session
	var done bool
	rt, _, addr := server(t, upgrade.Options{Accept: accept, OnOpen: func(s upgrade.Session) { session = s }, Core: zws.Options{
		OnComplete: func(tk zws.Ticket) { _ = tk.Return(); done = true },
	}})
	c := dial(t, addr)
	write(t, c, request)
	pollNative(t, func() bool { return session.Valid() }, rt)
	read(t, c, response)
	payload := []byte("message")
	var wait iox.Backoff
	wait.SetMax(time.Millisecond)
	send := func() {
		done = false
		if _, err := session.Send(zws.OpText, payload); err != nil {
			panic(err)
		}
		deadline := time.Now().Add(time.Second)
		for !done {
			if !time.Now().Before(deadline) {
				panic("send timeout")
			}
			if err := rt.Poll(); err == iox.ErrWouldBlock {
				wait.Wait()
			} else if err != nil {
				panic(err)
			} else {
				wait.Reset()
			}
		}
	}
	if first, reused := testalloc.Count(send); first != 0 || reused != 0 {
		t.Fatalf("native send allocations on first use = %d, across %d reuses = %d", first, testalloc.Reuses, reused)
	}
}

// An admitted record can outlive the decision to stop. Drive the real
// provider until both the receipt and the retained suffix have been released.
func TestCutoffAfterAdmission(t *testing.T) {
	for _, phase := range []string{"opening", "message", "permission", "input", "pending"} {
		t.Run(phase, func(t *testing.T) {
			allowed := true
			p := guarded(t, urex.ResumeFrontier, func(urex.PolicyView[struct{}]) bool { return allowed })
			var s upgrade.Session
			var failure, closed error
			var callbacks, wakes int
			var b *upgrade.Binding
			rt, b, addr := server(t, upgrade.Options{Accept: accept, Policy: p, Check: p.Check,
				OnOpen: func(x upgrade.Session) {
					s = x
					if phase == "input" {
						allowed = false
					}
				},
				OnOpenError: func(_ urex.Endpoint, e error) { failure = e },
				Core: zws.Options{
					Wake:    func() { wakes++ },
					OnChunk: func(*zws.Conn, zws.Chunk) { t.Fatal("input after cutoff") },
					OnComplete: func(tk zws.Ticket) {
						r, ok := tk.Observe()
						if !ok || !r.Done || r.Err == nil || tk.Return() != nil {
							t.Fatal(r)
						}
						callbacks++
					},
					OnClose: func(c *zws.Conn, e error) {
						if _, ok := b.Session(c); ok {
							t.Fatal("still published")
						}
						closed = e
					},
				},
			})
			c := dial(t, addr)
			if phase == "input" {
				write(t, c, request+frame(zws.OpText, "x"))
				pollNative(t, func() bool { return closed != nil && p.Stats().Residents == 0 }, rt)
				return
			}
			write(t, c, request)
			if phase == "message" || phase == "pending" {
				pollNative(t, func() bool { return s.Valid() }, rt)
				if _, err := s.Send(zws.OpText, []byte("bye")); err != nil {
					t.Fatal(err)
				}
				if phase == "pending" {
					allowed = false
				}
			}
			if phase != "pending" {
				pollNative(t, func() bool { return p.Stats().Used.Receipts == 1 }, rt)
			}
			if phase == "permission" || phase == "pending" {
				allowed = false
				b.Wake()
				pollNative(t, func() bool { return p.Stats().Residents == 0 }, rt)
			} else if err := rt.Shutdown(); err != nil {
				t.Fatal(err)
			}
			if s.Valid() || p.Stats().Used != (urex.Resources{}) {
				t.Fatal(s.Valid(), p.Stats())
			}
			if phase == "message" || phase == "pending" {
				if closed == nil || failure != nil || callbacks != 1 || wakes == 0 {
					t.Fatal(closed, failure, callbacks, wakes)
				}
			} else if failure == nil || closed != nil || s != (upgrade.Session{}) {
				t.Fatal(failure, closed, s)
			}
		})
	}
}

func TestTimeoutAndLoanCapacity(t *testing.T) {
	for _, phase := range []string{"close", "loan"} {
		t.Run(phase, func(t *testing.T) {
			var failure error
			o := upgrade.Options{Accept: accept, OnOpenError: func(_ urex.Endpoint, err error) { failure = err }}
			switch phase {
			case "close":
				o.CloseTimeout = 20 * time.Millisecond
				o.OnOpen = func(s upgrade.Session) {
					if err := s.Close(1000, nil, time.Time{}); err != nil {
						t.Fatal(err)
					}
				}
				o.Core.OnClose = func(_ *zws.Conn, err error) { failure = err }
			case "loan":
				opts := budget(1, 1)
				opts.Budget.Waiters = 0
				p := policyFor(t, opts)
				o.Policy, o.Check = p, p.Check
			}
			rt, _, addr := server(t, o)
			write(t, dial(t, addr), request)
			pollNative(t, func() bool { return failure != nil }, rt)
			if phase == "loan" && failure != zws.ErrBufferFull || phase != "loan" && failure != zws.ErrDeadline {
				t.Fatal(failure)
			}
		})
	}
}

func TestEarlyEOFRevokesSession(t *testing.T) {
	checkInputLoss(t, zws.ErrAbnormal)
}

func TestInputLoanFailureRevokesSession(t *testing.T) {
	checkInputLoss(t, zws.ErrBufferFull)
}

func checkInputLoss(t *testing.T, want error) {
	t.Helper()
	p := policyFor(t, budget(1, 1))
	var session upgrade.Session
	var observed bool
	var closed error
	// This driver runs after delivery and before WebSocket cleanup.
	other, err := urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stop bool) urex.DriverState {
		if stop || closed != nil {
			return urex.DriverState{Retired: stop}
		}
		if session == (upgrade.Session{}) || session.Valid() {
			return urex.DriverState{Ready: true}
		}
		observed = true
		checkStaleSession(t, session)
		return urex.DriverState{}
	}})
	if err != nil {
		t.Fatal(err)
	}
	rt, _, addr := server(t, upgrade.Options{
		Accept: accept, Policy: p, Check: p.Check,
		OnOpen: func(s upgrade.Session) { session = s },
		Core: zws.Options{
			OnClose: func(_ *zws.Conn, err error) {
				if !observed {
					t.Error("session still live at the last driver visit before OnClose")
				}
				closed = err
			},
			OnComplete: func(tk zws.Ticket) {
				_ = tk.Return()
				t.Error("ticket issued after input loss")
			},
		},
	}, other.Middleware())
	c := dial(t, addr)
	write(t, c, request)
	pollNative(t, func() bool { return session.Valid() }, rt)
	read(t, c, response)

	if want == zws.ErrAbnormal {
		if err := c.CloseWrite(); err != nil {
			t.Fatal(err)
		}
	} else {
		// Occupy the only waiter so the binding cannot retain the next chunk.
		held, err := p.Reserve(session.Endpoint(), urex.Resources{Waiters: 1})
		if err != nil {
			t.Fatal(err)
		}
		write(t, c, frame(zws.OpText, "hi"))
		pollNative(t, func() bool { return closed != nil }, rt)
		if err := held.Return(); err != nil {
			t.Fatal(err)
		}
	}
	pollNative(t, func() bool { return closed != nil && p.Stats().Residents == 0 }, rt)
	if closed != want || p.Stats().Used != (urex.Resources{}) {
		t.Fatalf("observed %t, close %v, policy %+v", observed, closed, p.Stats())
	}
}

func TestDenyBeforeAccept(t *testing.T) {
	for _, phase := range []string{"transport", "driver"} {
		t.Run(phase, func(t *testing.T) {
			allowed := phase == "driver"
			p := guarded(t, urex.ResumeFrontier, func(urex.PolicyView[struct{}]) bool { return allowed })
			var failure error
			rt, _, addr := server(t, upgrade.Options{Policy: p,
				Check: func(e urex.Endpoint, at urex.Frontier) error {
					allowed = false
					return p.Check(e, at)
				},
				Accept: func(urex.Endpoint, upgrade.Request) (string, error) {
					t.Fatal("unauthorized opening")
					return "", nil
				},
				OnOpenError: func(_ urex.Endpoint, err error) { failure = err },
			})
			write(t, dial(t, addr), request)
			pollNative(t, func() bool { return failure != nil && p.Stats().Residents == 0 }, rt)
			// The transport can close before OnData. Only an explicit driver
			// check receives the policy cause. FinalizeConn carries identity alone.
			want := zws.ErrAbnormal
			if phase == "driver" {
				want = urex.ErrPolicyGuard
			}
			if failure != want {
				t.Fatal(failure)
			}
		})
	}
}

func TestOpeningDeadlineAfterAdmission(t *testing.T) {
	p := allow(t)
	var failure error
	rt, _, addr := server(t, upgrade.Options{Policy: p, Check: p.Check, OpenTimeout: 100 * time.Millisecond, Accept: accept,
		OnOpen:      func(upgrade.Session) { t.Fatal("late publication") },
		OnOpenError: func(_ urex.Endpoint, err error) { failure = err },
	})
	write(t, dial(t, addr), request)
	pollNative(t, func() bool { return p.Stats().Used.Receipts == 1 }, rt)
	// Delay owner service while the transport owns the response.
	time.Sleep(110 * time.Millisecond)
	pollNative(t, func() bool { return failure != nil && p.Stats().Residents == 0 }, rt)
	if failure != zws.ErrDeadline || p.Stats().Used != (urex.Resources{}) {
		t.Fatal(failure, p.Stats())
	}
}

// Expiry before and during Accept both leave the wire empty. Count the
// decisions to distinguish the two cases.
func TestOpeningExpiresWithinTurn(t *testing.T) {
	const limit = 100 * time.Millisecond
	for _, tc := range []struct {
		phase     string
		decisions int
		wire      string
	}{
		{"beforeAccept", 0, ""},
		{"decision", 1, ""},
		{"publication", 1, response},
		{"refusal", 1, forbidden},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			opts := budget(1, 1)
			opts.Observations = 16
			p := policyFor(t, opts)
			var cause error
			var paused bool
			var decisions, callbacks int
			rt, _, addr := server(t, upgrade.Options{
				Policy: p, OpenTimeout: limit,
				Check: func(e urex.Endpoint, at urex.Frontier) error {
					if !paused && (tc.phase == "beforeAccept" || p.Stats().ReleasedBlocks != 0) {
						paused = true
						time.Sleep(limit)
					}
					return p.Check(e, at)
				},
				Accept: func(e urex.Endpoint, r upgrade.Request) (string, error) {
					decisions++
					switch tc.phase {
					case "decision":
						paused = true
						time.Sleep(limit)
					case "refusal":
						return "", errors.New("access denied")
					}
					return accept(e, r)
				},
				OnOpen: func(upgrade.Session) { t.Fatal("published after timeout") },
				OnOpenError: func(_ urex.Endpoint, err error) {
					callbacks++
					cause = err
				},
			})
			c := dial(t, addr)
			write(t, c, request)
			pollNative(t, func() bool { return callbacks != 0 && p.Stats().Residents == 0 }, rt)
			if !paused || cause != zws.ErrDeadline || p.Stats().Used != (urex.Resources{}) {
				t.Fatal(paused, cause, p.Stats())
			}
			if decisions != tc.decisions || callbacks != 1 {
				t.Errorf("Accept calls %d, want %d, OnOpenError calls %d, want 1", decisions, tc.decisions, callbacks)
			}
			if data, err := io.ReadAll(c); err != nil || string(data) != tc.wire {
				t.Fatalf("read %q, %v, want %q", data, err, tc.wire)
			}
		})
	}
}

func TestShutdownBeforeDisconnect(t *testing.T) {
	var sessions [2]upgrade.Session
	var opened, disconnected, completed, closed int
	var held zws.Ticket
	o := upgrade.Options{
		Sessions: len(sessions), Accept: accept,
		OnOpen: func(s upgrade.Session) {
			sessions[opened] = s
			opened++
		},
		Core: zws.Options{
			OnComplete: func(tk zws.Ticket) {
				completed++
				r, ok := tk.Observe()
				if tk != held || !ok || !r.Done || !r.Released || r.Written != 0 || r.WireWritten != 0 || r.Err != zws.ErrClosed {
					t.Errorf("unexpected completion %+v, held %t", r, tk == held)
				}
				if err := tk.Return(); err != nil {
					t.Error(err)
				}
			},
			OnClose: func(_ *zws.Conn, err error) {
				closed++
				if err != zws.ErrAbnormal {
					t.Errorf("forced close returned %v", err)
				}
			},
		},
	}
	rt, _, addr := serverWithDisconnect(t, o, func(context.Context, urex.Conn) {
		disconnected++
		if disconnected != 1 {
			return
		}
		// The driver has received Stop, but the sibling endpoint is still
		// attached. Neither handle may admit work during teardown.
		if completed != 0 || closed != 0 {
			t.Error("session callbacks ran before driver cleanup")
		}
		for _, s := range sessions {
			checkStaleSession(t, s)
		}
	})
	for i := range sessions {
		c := dial(t, addr)
		write(t, c, request)
		pollNative(t, func() bool { return opened == i+1 }, rt)
		read(t, c, response)
	}
	var err error
	held, err = sessions[0].Send(zws.OpText, []byte("queued"))
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if disconnected != 2 || completed != 1 || closed != 2 {
		t.Fatalf("disconnects %d, completions %d, closes %d", disconnected, completed, closed)
	}
}

func TestShutdownWithHeldTicket(t *testing.T) {
	var rt *urex.Runtime
	var ticket zws.Ticket
	var closed int
	rt, _, addr := server(t, upgrade.Options{
		Accept: accept,
		OnOpen: func(s upgrade.Session) {
			if _, err := s.Send(zws.OpText, []byte("hi")); err != nil {
				t.Fatal(err)
			}
		},
		Core: zws.Options{
			OnComplete: func(tk zws.Ticket) { ticket = tk },
			OnClose: func(_ *zws.Conn, err error) {
				closed++
				if err != nil || rt.Shutdown() != iox.ErrWouldBlock {
					t.Error("expected clean close and deferred shutdown", err)
				}
			},
		},
	})
	c := dial(t, addr)
	write(t, c, request)
	pollNative(t, func() bool { return ticket != (zws.Ticket{}) }, rt)
	read(t, c, response+"\x81\x02hi")
	write(t, c, frame(zws.OpClose, ""))
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return closed != 0 }, rt)
	read(t, c, "\x88\x00")
	result, ok := ticket.Observe()
	if !ok || !result.Done || result.Written != 2 || result.Err != nil || ticket.Return() != nil {
		t.Fatal(result, ok)
	}
	if err := rt.Shutdown(); err != nil || closed != 1 {
		t.Fatal(err, closed)
	}
}

func TestIndependentConnections(t *testing.T) {
	var first, second upgrade.Session
	var done bool
	var failure error
	rt, _, addr := server(t, upgrade.Options{Sessions: 2, Accept: accept,
		OnOpen: func(s upgrade.Session) {
			if first.Valid() {
				second = s
			} else {
				first = s
			}
		},
		Core: zws.Options{
			OnClose: func(_ *zws.Conn, err error) { failure = err },
			OnComplete: func(tk zws.Ticket) {
				r, _ := tk.Observe()
				if r.Err != nil || tk.Return() != nil {
					t.Fatal(r)
				}
				done = true
			},
		},
	})
	a := dial(t, addr)
	write(t, a, request)
	pollNative(t, func() bool { return first.Valid() }, rt)
	b := dial(t, addr)
	write(t, b, request)
	pollNative(t, func() bool { return second.Valid() }, rt)
	if first.Endpoint() == second.Endpoint() {
		t.Fatal("aliased sessions")
	}
	read(t, a, response)
	read(t, b, response)
	write(t, a, "\x81\x00") // Client data must be masked.
	pollNative(t, func() bool { return failure != nil }, rt)
	if failure != zws.ErrProtocolViolation || first.Valid() || !second.Valid() {
		t.Fatal(failure, first.Valid(), second.Valid())
	}
	if _, err := second.Send(zws.OpText, []byte("ok")); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return done }, rt)
	read(t, b, "\x81\x02ok")
}
