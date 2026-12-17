// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"context"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

func roleParent(residents int) h2urex.Options {
	return h2urex.Options{Residents: residents, Quantum: 2, Core: zh2.Options{Streams: 4, Commands: 4, CommandBytes: 1024, HeaderBlockBytes: 16384}}
}

// Exercise Runtime.Run's idle path with no socket traffic. A wake issued
// inside Step must survive even though that visit returns Ready=false.
func TestNativeRoleIdle(t *testing.T) {
	var driver *urex.Driver
	var r *urex.Runtime
	var due time.Time
	var visits int
	var err error
	driver, err = urex.NewDriver(urex.DriverOptions{Step: func(now time.Time, stop bool) urex.DriverState {
		if stop {
			return urex.DriverState{Retired: true}
		}
		visits++
		switch visits {
		case 1:
			if driver.Wake() != nil || driver.Wake() != nil {
				t.Fatal("wake")
			}
		case 2:
			due = now.Add(25 * time.Millisecond)
			return urex.DriverState{Deadline: due}
		case 3:
			if now.Before(due) {
				t.Fatal("early application visit")
			}
			r.Stop()
		default:
			t.Fatal("unrequested visit")
		}
		return urex.DriverState{}
	}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := wsurex.New(wsurex.Options{Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	cfg := roleParent(1)
	cfg.Core, err = b.Wrap(cfg.Core)
	if err != nil {
		t.Fatal(err)
	}
	parent, err := h2urex.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := parent.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		t.Fatal(err)
	}
	opts.Options = []func(*uring.Options){func(o *uring.Options) { o.Entries = uring.EntriesPico; o.LockedBufferMem = 1 << 18 }}
	r, err = urex.NewRuntime(urex.Apply(urex.NoopHandler{}, driver.Middleware(), b.Middleware(parent)), opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Run(ctx); err != nil || visits != 3 {
		t.Fatal("idle driver", visits, err)
	}
}

func openSession(t *testing.T) func(*wsurex.Binding, *zh2.Conn) {
	return func(b *wsurex.Binding, c *zh2.Conn) {
		if _, err := b.Open(c, request); err != nil {
			t.Fatal(err)
		}
	}
}

// Withhold the first receipt until the wait has expired, or never send it.
// No timer goroutine. The poller must revisit the idle application driver.
func TestNativeSessionTurn(t *testing.T) {
	for _, placement := range []string{"before", "after"} {
		for _, mode := range []string{"late", "silent"} {
			t.Run(placement+"/"+mode, func(t *testing.T) {
				for _, typed := range []bool{false, true} {
					runNativeTurn(t, placement, mode, typed)
				}
			})
		}
	}
}
func runNativeTurn(t *testing.T, placement, mode string, typed bool) {
	t.Helper()
	f := editPair{editTurn: editTurn{typed: typed}, revisionWrite: revisionWrite{revision: 7}}
	cbClose := func(_ *zws.Conn, e error) {
		if e != nil {
			t.Error(e)
		}
		f.closes++
	}
	sr, _ := native(t, wsurex.Options{Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { f.server = s },
		Core: zws.Options{Commands: 1, AssemblyBytes: 16, OnClose: cbClose,
			OnComplete: func(k zws.Ticket) {
				if f.outgoing.ticket != k || !f.outgoing.settle() || f.outgoing.value.id != 0 {
					t.Fatal("server collector")
				}
				f.returns++
			},
			OnMessage: func(_ *zws.Conn, m zws.Message) {
				if !f.stage(m) || int(f.staged.id) != 17+f.applied {
					t.Fatal("out of turn")
				}
				if !f.commit(true, true) {
					t.Fatal("reserved receipt")
				}
				f.applied++
			}}}, nil)
	epoch := time.Now()
	clock := func() int { return int(time.Since(epoch)) }
	var work *urex.Driver
	wake := func() {
		if err := work.Wake(); err != nil {
			t.Error(err)
		}
	}
	var bind *wsurex.Binding
	options := wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) { f.client = s },
		Core: zws.Options{Commands: 1, AssemblyBytes: 16, OnClose: cbClose,
			OnMessage: func(c *zws.Conn, m zws.Message) {
				if g, ok := bind.Session(c); !ok || g != f.client || len(m.Payload) != 2 || m.Opcode != zws.OpBinary {
					t.Fatal("client routing")
				}
				f.history = f.history.Step(observation{at: clock(), reply: editReply{m.Payload[0], m.Payload[1]}})
				wake()
			}, OnComplete: func(k zws.Ticket) {
				if f.ct != k {
					t.Fatal("client collector")
				}
				f.history = f.history.Step(observation{at: clock(), written: true})
				f.collect(k)
				f.ct = zws.Ticket{}
				wake()
			}}}
	var active bool
	var err error
	var steps int
	work, err = urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stopping bool) urex.DriverState {
		if stopping || !active {
			return urex.DriverState{Retired: stopping}
		}
		steps++
		f.service(clock(), false)
		x := f.history.Observe().Right
		if x.turn == sealed {
			active = false
			if err := f.client.Close(zws.CloseNormal, nil, time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			return urex.DriverState{}
		}
		if x.turn == available && x.key == 17 && f.ct == (zws.Ticket{}) {
			if x.verdict != expired || x.value != (editReply{17, 10}) || f.discards != 1 || f.answers != 0 {
				t.Fatal("revived", x)
			}
			due := f.now + int(3*time.Second)
			if ok, err := f.try(edit{18, 5}, due, due, true); !ok || err != nil {
				t.Fatal("no successor", err)
			}
			x = f.history.Observe().Right
		}
		if x.turn == awaiting {
			d := x.deadline
			if x.verdict != undecided {
				d = x.cutoff
			}
			return urex.DriverState{Deadline: epoch.Add(time.Duration(d))}
		}
		return urex.DriverState{}
	}})
	if err != nil {
		t.Fatal(err)
	}
	cr, b := nativeWithDriver(t, options, roleParent(1), openSession(t), work, placement == "after")
	bind = b
	if _, err = cr.Connect("tcp4", listen(t, sr)); err != nil {
		t.Fatal(err)
	}
	until := func(done func() bool) { pollNative(t, done, cr, sr) }
	until(func() bool { return f.client.Valid() && f.server.Valid() })
	epoch = time.Now()
	f.now = 0
	u := int(3 * time.Second)
	if mode == "silent" {
		u = int(50 * time.Millisecond)
	}
	if ok, err := f.try(edit{17, 3}, int(10*time.Millisecond), u, true); err != nil || !ok {
		t.Fatal(err)
	}
	active = true
	wake()
	until(func() bool { return f.discards == 1 && f.applied == 1 && f.returns >= 1 })
	if f.attempts != 1 || f.answers != 0 || f.history.Observe().Right.verdict != expired {
		t.Fatal("early second send", f.cut())
	}
	send := func() {

		if ok, err := f.disclose(f.server, true, &f.outgoing); !ok || err != nil {
			t.Fatal("receipt", err)
		}
	}
	if mode == "late" {
		send()
		until(func() bool { return f.applied == 2 && f.outgoing.ticket == (zws.Ticket{}) })
		send()
		until(func() bool { return f.returns == 4 && f.answers == 1 })
		if f.history.Observe().Right.value != (editReply{18, 15}) || f.previous.verdict != expired || f.previous.value != (editReply{17, 10}) {
			t.Fatal(f.cut())
		}
		active = false
		if err = f.client.Close(zws.CloseNormal, nil, time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	until(func() bool { return f.closes == 2 })
	if mode == "silent" {
		// The application accepts the recovery record when the transport closes.

		var dst recoverySlot
		if !f.recover(&dst) {
			t.Fatal("no transfer")
		}
		saved := dst.result.value
		if saved != (editReply{17, 10}) || f.applied != 1 || f.returns != 1 || f.history.Observe().Right.turn != sealed {
			t.Fatal("silence", saved, f.cut())
		}
	}
	if f.discards != 1 || f.k != nil || f.receiving || active {
		t.Fatal("unfinished", f.cut())
	}
}

// Only the caller initiates an opening. A refusal must leave a wake for the
// application after the slot is released, in either middleware order.
func TestNativeRoleReopen(t *testing.T) {
	for _, mode := range []string{"work-outside", "work-inside"} {
		t.Run(mode, func(t *testing.T) {
			var client wsurex.Session
			var endpoint urex.Endpoint
			var held zws.Ticket
			var published, closed, attempts int
			var run, blocked bool
			var work *urex.Driver
			wake := func() {
				if blocked {
					if err := work.Wake(); err != nil {
						t.Fatal(err)
					}
				}
			}
			closedOne := func(_ *zws.Conn, e error) {
				if e != nil {
					t.Error(e)
				}
				closed++
			}
			sr, _ := native(t, wsurex.Options{Sessions: 2, Accept: accept, Core: zws.Options{OnClose: closedOne}}, nil)
			var binding *wsurex.Binding
			options := wsurex.Options{
				Sessions: 1, OnOpen: func(s wsurex.Session) { client = s; published++ },
				Core: zws.Options{Commands: 1, OnClose: closedOne, Wake: wake},
			}
			var err error
			work, err = urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stopping bool) urex.DriverState {
				if stopping || !run {
					return urex.DriverState{Retired: stopping}
				}
				attempts++
				if attempts == 1 {
					if err := held.Return(); err != nil {
						t.Fatal(err)
					}
					if ref, err := binding.OpenEndpoint(endpoint, request); !iox.IsWouldBlock(err) || ref != (zh2.StreamRef{}) {
						t.Fatal("early retry", err)
					}
					blocked = true
					return urex.DriverState{}
				}
				if attempts != 2 {
					t.Fatal("unbounded recheck")
				}
				if _, err := binding.OpenEndpoint(endpoint, request); err != nil {
					t.Fatal("late retry", err)
				}
				blocked, run = false, false
				return urex.DriverState{}
			}})
			if err != nil {
				t.Fatal(err)
			}
			cr, b := nativeWithDriver(t, options, roleParent(1), openSession(t), work, mode == "work-inside")
			binding = b
			conn, err := cr.Connect("tcp4", listen(t, sr))
			if err != nil {
				t.Fatal(err)
			}
			pollNative(t, func() bool { return published == 1 }, cr, sr)
			var ok bool
			endpoint, ok = cr.Endpoint(conn)
			if !ok {
				t.Fatal("endpoint")
			}
			old := client
			held, err = client.Ping(nil)
			if err != nil {
				t.Fatal(err)
			}
			pollNative(t, func() bool { r, ok := held.Observe(); return ok && r.Done && r.Err == nil }, cr, sr)
			if err := client.Close(zws.CloseNormal, nil, time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			pollNative(t, func() bool { return closed == 2 }, cr, sr)
			if old.Valid() {
				t.Fatal("old handle is live")
			}
			run = true
			if err := work.Wake(); err != nil {
				t.Fatal(err)
			}
			pollNative(t, func() bool { return published == 2 }, cr, sr)
			if attempts != 2 || run || old == client || !client.Valid() {
				t.Fatal("failed replacement")
			}
			if err := client.Close(zws.CloseNormal, nil, time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			pollNative(t, func() bool { return closed == 4 }, cr, sr)
		})
	}
}
