// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package upgrade_test

import (
	"testing"
	"time"

	"code.hybscloud.com/urex"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/upgrade"
)

func TestCloseTimeoutFromOpenCallback(t *testing.T) {
	const timeout = time.Second
	var session upgrade.Session
	var earliest time.Time
	rt, _, addr := server(t, upgrade.Options{
		Accept: accept, CloseTimeout: timeout,
		OnOpen: func(s upgrade.Session) {
			session = s
			earliest = time.Now().Add(timeout)
			if err := s.Close(zws.CloseNormal, nil, time.Time{}); err != nil {
				t.Fatal(err)
			}
		},
	})
	c := dial(t, addr)
	write(t, c, request)
	pollNative(t, func() bool { return session.Valid() && !session.Core().Deadline().IsZero() }, rt)
	if due := session.Core().Deadline(); due.Before(earliest) {
		t.Fatalf("close timeout started %v before Close", earliest.Sub(due))
	}
}

func TestCloseDeadlineWithinTurn(t *testing.T) {
	var session upgrade.Session
	var due time.Time
	var delayed, closed bool
	var cause error
	other, err := urex.NewDriver(urex.DriverOptions{Step: func(now time.Time, stop bool) urex.DriverState {
		if stop || due.IsZero() || closed || delayed {
			return urex.DriverState{Retired: stop}
		}
		if session.Valid() {
			return urex.DriverState{Ready: true}
		}
		// Both transport ends have arrived. Simulate descheduling the
		// owner between the start of this turn and WebSocket service.
		if !now.Before(due) {
			t.Fatal("transport did not finish before the deadline")
		}
		delayed = true
		time.Sleep(time.Until(due))
		return urex.DriverState{}
	}})
	if err != nil {
		t.Fatal(err)
	}
	rt, _, addr := server(t, upgrade.Options{
		Accept: accept, OnOpen: func(s upgrade.Session) { session = s },
		Core: zws.Options{
			OnPeerClose: func(c *zws.Conn, _ uint16, _ []byte) {
				due = time.Now().Add(250 * time.Millisecond)
				c.SetDeadline(due)
				if err := other.Wake(); err != nil {
					t.Fatal(err)
				}
			},
			OnClose: func(_ *zws.Conn, err error) { closed, cause = true, err },
		},
	}, other.Middleware())
	c := dial(t, addr)
	write(t, c, request)
	pollNative(t, func() bool { return session.Valid() }, rt)
	read(t, c, response)
	write(t, c, frame(zws.OpClose, ""))
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return closed }, rt)
	read(t, c, "\x88\x00")
	if !delayed || cause != zws.ErrDeadline {
		t.Fatalf("delayed %v, close result %v", delayed, cause)
	}
}
