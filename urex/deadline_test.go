// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

func TestNativeLateOpeningResponse(t *testing.T) {
	const limit = 250 * time.Millisecond
	// The server can receive the reset and the next CONNECT in one turn,
	// before it retires the first session.
	sr, _ := native(t, wsurex.Options{Sessions: 2, Accept: accept}, nil)
	var delayed bool
	parent := h2urex.Options{Residents: 1}
	parent.Core.Check = func(e zh2.Event) error {
		// Hold the first response inside HTTP/2 until the opening expires.
		// No driver can run between this guard and header delivery.
		if e.Frontier == zh2.ReceiveHeadersFrontier && !delayed {
			delayed = true
			time.Sleep(limit)
		}
		return nil
	}
	var opened, failed int
	var cause error
	cr, binding := nativeParent(t, wsurex.Options{
		Sessions: 1, OpenTimeout: limit,
		OnOpen: func(wsurex.Session) { opened++ },
		OnOpenError: func(_ zh2.StreamRef, err error) {
			failed++
			cause = err
		},
	}, parent, func(b *wsurex.Binding, c *zh2.Conn) {
		if _, err := b.Open(c, request); err != nil {
			t.Fatal(err)
		}
	})
	conn, err := cr.Connect("tcp4", listen(t, sr))
	if err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return opened+failed > 0 }, cr, sr)
	if !delayed || opened != 0 || failed != 1 || cause != zws.ErrDeadline {
		t.Fatalf("delayed %v, opened %d, failed %d, cause %v", delayed, opened, failed, cause)
	}

	// The client can reuse its endpoint and only session slot.
	e, ok := cr.Endpoint(conn)
	if !ok {
		t.Fatal("timeout closed the parent")
	}
	cause = nil
	if _, err := binding.OpenEndpoint(e, request); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return opened+failed > 1 }, cr, sr)
	if opened != 1 || failed != 1 {
		t.Fatalf("after retry opened %d, failed %d, cause %v", opened, failed, cause)
	}
}

func TestNativeExpiredResponseBeforeRetry(t *testing.T) {
	const limit = 100 * time.Millisecond
	var blocked, delayed bool
	app, err := urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stop bool) urex.DriverState {
		if !stop && blocked {
			// The round starts on time, but the WebSocket driver runs later.
			time.Sleep(limit)
			delayed = true
		}
		return urex.DriverState{Retired: stop}
	}})
	if err != nil {
		t.Fatal(err)
	}
	parent := roleParent(1)
	parent.Core.Check = func(e zh2.Event) error {
		if e.Frontier != zh2.SendHeadersFrontier {
			return nil
		}
		if delayed {
			t.Error("retried response after the opening deadline")
			return zh2.ErrDraining
		}
		blocked = true
		return iox.ErrWouldBlock
	}
	var cause error
	sr, server := nativeWithDriver(t, wsurex.Options{
		Sessions: 1, Accept: accept, OpenTimeout: limit,
		OnOpenError: func(_ zh2.StreamRef, err error) { cause = err },
	}, parent, nil, app, true)
	var clientErr error
	cr, _ := native(t, wsurex.Options{
		Sessions:    1,
		OnOpenError: func(_ zh2.StreamRef, err error) { clientErr = err },
	}, openSession(t))
	if _, err := cr.Connect("tcp4", listen(t, sr)); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return blocked }, cr, sr)
	if err := app.Wake(); err != nil {
		t.Fatal(err)
	}
	server.Wake()
	pollNative(t, func() bool { return clientErr != nil }, cr, sr)
	if !delayed || cause != zws.ErrDeadline || clientErr != zws.ErrAbnormal {
		t.Fatalf("delayed %v, server error %v, client error %v", delayed, cause, clientErr)
	}
}

func TestNativeLateResponseRetry(t *testing.T) {
	const limit = 100 * time.Millisecond
	var attempts, opened, failed int
	var cause error
	parent := h2urex.Options{Residents: 1}
	parent.Core.Check = func(e zh2.Event) error {
		if e.Frontier == zh2.SendHeadersFrontier {
			attempts++
			switch attempts {
			case 1:
				return iox.ErrWouldBlock
			case 2:
				// Admission started on time. It finishes after the deadline.
				time.Sleep(limit)
			}
		}
		return nil
	}
	sr, server := nativeParent(t, wsurex.Options{
		Sessions: 1, Accept: accept, OpenTimeout: limit,
		OnOpen: func(wsurex.Session) { opened++ },
		OnOpenError: func(_ zh2.StreamRef, err error) {
			failed++
			cause = err
		},
	}, parent, nil)
	var clientOpen, clientFailed int
	cr, client := native(t, wsurex.Options{
		Sessions:    1,
		OnOpen:      func(wsurex.Session) { clientOpen++ },
		OnOpenError: func(zh2.StreamRef, error) { clientFailed++ },
	}, func(b *wsurex.Binding, c *zh2.Conn) {
		if _, err := b.Open(c, request); err != nil {
			t.Fatal(err)
		}
	})
	conn, err := cr.Connect("tcp4", listen(t, sr))
	if err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return attempts > 0 }, cr, sr)
	server.Wake()
	pollNative(t, func() bool { return clientOpen+clientFailed > 0 }, cr, sr)
	if attempts != 2 || opened != 0 || failed != 1 || cause != zws.ErrDeadline || clientOpen != 0 {
		t.Fatalf("attempts %d, opened %d, failed %d, cause %v, client opens %d", attempts, opened, failed, cause, clientOpen)
	}

	// The server still had to collect the accepted response ticket.
	e, ok := cr.Endpoint(conn)
	if !ok {
		t.Fatal("timeout closed the parent")
	}
	if _, err := client.OpenEndpoint(e, request); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return clientOpen+clientFailed > 1 }, cr, sr)
	if opened != 1 || failed != 1 || clientOpen != 1 || clientFailed != 1 {
		t.Fatal("the next opening could not reuse both slots")
	}
}

func TestCloseTimeoutFromDriver(t *testing.T) {
	const timeout = time.Second
	sr, _ := native(t, wsurex.Options{Sessions: 1, Accept: accept}, nil)
	var client wsurex.Session
	var earliest time.Time
	// Place the application before WebSocket service in the same turn.
	app, err := urex.NewDriver(urex.DriverOptions{Step: func(_ time.Time, stop bool) urex.DriverState {
		if !stop && client.Valid() {
			earliest = time.Now().Add(timeout)
			if err := client.Close(zws.CloseNormal, nil, time.Time{}); err != nil {
				t.Fatal(err)
			}
		}
		return urex.DriverState{Retired: stop}
	}})
	if err != nil {
		t.Fatal(err)
	}
	cr, _ := nativeWithDriver(t, wsurex.Options{
		Sessions: 1, CloseTimeout: timeout,
		OnOpen: func(s wsurex.Session) { client = s },
	}, roleParent(1), openSession(t), app, true)
	if _, err := cr.Connect("tcp4", listen(t, sr)); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return client.Valid() }, cr, sr)
	if err := app.Wake(); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return client.Valid() && !client.Core().Deadline().IsZero() }, cr)
	if due := client.Core().Deadline(); due.Before(earliest) {
		t.Fatalf("close timeout started %v before Close", earliest.Sub(due))
	}
}

func TestSessionCloseDeadline(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset time.Duration
		want   error
	}{
		{"before", -time.Nanosecond, nil},
		{"at", 0, zws.ErrDeadline},
		{"after", time.Nanosecond, zws.ErrDeadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var client, server wsurex.Session
			var closed int
			core := zws.Options{OnClose: func(c *zws.Conn, err error) {
				closed++
				if err != tc.want {
					t.Errorf("role %v closed with %v, want %v", c.Role(), err, tc.want)
				}
			}}
			p := newPair(t, wsurex.Options{
				Sessions: 1, Core: core, OnOpen: func(s wsurex.Session) { client = s },
			}, wsurex.Options{
				Sessions: 1, Core: core, Accept: accept, CloseTimeout: time.Second,
				OnOpen: func(s wsurex.Session) { server = s },
			}, zh2.Options{})
			p.open(t)
			cc, sc := client.Core(), server.Core()
			due := p.now.Add(time.Second)
			if err := client.Close(zws.CloseNormal, nil, due); err != nil {
				t.Fatal(err)
			}
			step := func() {
				p.a.Step(p.now, false)
				p.b.Step(p.now, false)
			}
			step()
			flushParent(t, p.client, p.server)
			step()
			flushParent(t, p.server, p.client)
			step()
			if closed != 0 || !cc.Deadline().Equal(due) || !sc.Deadline().Equal(due) {
				t.Fatal("expected both endpoints to be waiting for the final DATA")
			}
			// One DATA completes the client's output and the server's input.
			p.now = due.Add(tc.offset)
			flushParent(t, p.client, p.server)
			step()
			if closed != 2 || !cc.Retired() || !sc.Retired() {
				t.Fatalf("closes %d, retired client %v, server %v", closed, cc.Retired(), sc.Retired())
			}
			p.open(t)
			if closed != 2 || !client.Valid() || !server.Valid() {
				t.Fatal("session slots did not reopen cleanly")
			}
		})
	}
}
