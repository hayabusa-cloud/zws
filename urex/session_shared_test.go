// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"code.hybscloud.com/cove"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
	"testing"
	"time"
)

// A grant changes on the owner while both tunnels are idle. The server
// stores one immutable result per session. Delivery never repeats an edit.
func TestNativeRoleSharedOwner(t *testing.T) {
	t.Run("siblings", func(t *testing.T) { runSharedOwner(t, false, 2) })
	t.Run("parents", func(t *testing.T) { runSharedOwner(t, true, 2) })
	t.Run("indexed", func(t *testing.T) { runSharedOwner(t, true, 65) })
}

func runSharedOwner(t *testing.T, separate bool, slots int) {
	var clients, servers [2]wsurex.Session
	var staged [2]edit
	var owed, delivered [2]editReply
	var tickets [2]zws.Ticket
	var sc, cc, applied, steps, closed, returns int
	open := func(side *[2]wsurex.Session, n *int) func(wsurex.Session) {
		return func(s wsurex.Session) { side[*n] = s; *n++ }
	}
	lookup := func(b *wsurex.Binding, side [2]wsurex.Session, c *zws.Conn) int {
		s, ok := b.Session(c)
		if ok {
			for i, v := range side {
				if v == s {
					return i
				}
			}
		}
		t.Fatal("unknown session")
		return -1
	}
	finish := func(tk zws.Ticket) {
		if r, ok := tk.Observe(); !ok || !r.Done || r.Err != nil || r.Written != 2 || tk.Return() != nil {
			t.Fatal("ticket", r)
		}
		returns++
	}
	onClose := func(_ *zws.Conn, err error) {
		if err != nil {
			t.Error(err)
		}
		closed++
	}
	grant := [2]bool{false, true}
	q := roleTable{jobs: make([]roleJob, 2), budget: 1}
	for i := range q.jobs {
		q.jobs[i] = roleJob{generation: 1, run: func(job *roleJob, _ time.Time, stop bool) {
			if stop {
				job.run = nil
				return
			}
			steps++
			if e := staged[i]; e.id != 0 {
				applied++
				owed[i] = editReply{e.id, 7 + e.delta}
				staged[i] = edit{}
			}
			if r := owed[i]; r.id != 0 && cove.NeedExpr(grant[i], permitted) {
				tk, err := servers[i].Send(zws.OpBinary, []byte{r.id, r.revision})
				if err != nil {
					t.Fatal(err)
				}
				tickets[i] = tk
				owed[i] = editReply{}
			}
		}}
	}
	work, err := urex.NewDriver(urex.DriverOptions{Step: q.step})
	if err != nil {
		t.Fatal(err)
	}
	var binding *wsurex.Binding
	serverOptions := wsurex.Options{Sessions: slots, Accept: accept, OnOpen: open(&servers, &sc),
		Core: zws.Options{Commands: 1, AssemblyBytes: 16, OnClose: onClose,
			OnMessage: func(c *zws.Conn, m zws.Message) {
				i := lookup(binding, servers, c)
				if len(m.Payload) != 2 || m.Opcode != zws.OpBinary || staged[i].id != 0 || owed[i].id != 0 {
					t.Fatal("input")
				}
				staged[i] = edit{m.Payload[0], m.Payload[1]}
				q.signal(i, 1)
				if err := work.Wake(); err != nil {
					t.Fatal(err)
				}
			},
			OnComplete: func(tk zws.Ticket) {
				for i, v := range tickets {
					if v == tk {
						finish(tk)
						tickets[i] = zws.Ticket{}
						return
					}
				}
				t.Fatal("unknown ticket")
			},
		}}
	var body string
	parent := roleParent(2)
	parent.Core.OnHeaders = func(r zh2.StreamRef, _ []zh2.Header, end bool) {
		if !end || r == servers[0].Stream() || r == servers[1].Stream() {
			t.Fatal("ordinary route")
		}
		if _, err := r.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
			t.Fatal(err)
		}
		if _, err := r.SendData([]byte("ok"), true); err != nil {
			t.Fatal(err)
		}
	}
	sr, serverBinding := nativeWithDriver(t, serverOptions, parent, nil, work, false)
	binding = serverBinding
	var cb *wsurex.Binding
	clientOptions := wsurex.Options{Sessions: slots, OnOpen: open(&clients, &cc), Core: zws.Options{
		Commands: 1, AssemblyBytes: 16, OnComplete: finish, OnClose: onClose,
		OnMessage: func(c *zws.Conn, m zws.Message) {
			i := lookup(cb, clients, c)
			if len(m.Payload) != 2 || m.Opcode != zws.OpBinary || delivered[i].id != 0 {
				t.Fatal("duplicate or invalid receipt")
			}
			delivered[i] = editReply{m.Payload[0], m.Payload[1]}
		},
	}}
	clientParent := roleParent(2)
	clientParent.Core.OnData = func(_ zh2.StreamRef, data zh2.DataChunk, _ bool) { body += string(data.Bytes()) }
	cr, b := nativeParent(t, clientOptions, clientParent, openSession(t))
	cb = b
	address := listen(t, sr)
	conn, err := cr.Connect("tcp4", address)
	if err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return cc == 1 && sc == 1 }, cr, sr)
	endpoint, ok := cr.Endpoint(conn)
	if !ok {
		t.Fatal("no endpoint")
	}
	if separate {
		if _, err := cr.Connect("tcp4", address); err != nil {
			t.Fatal(err)
		}
	} else if _, err := cb.OpenEndpoint(endpoint, request); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return cc == 2 && sc == 2 }, cr, sr)
	if (clients[0].Stream().Connection() == clients[1].Stream().Connection()) == separate || clients[0].Stream() == clients[1].Stream() {
		t.Fatal("unexpected stream identity")
	}
	for i, s := range clients {
		if _, err := s.Send(zws.OpBinary, []byte{17, byte(3 + i)}); err != nil {
			t.Fatal(err)
		}
		pollNative(t, func() bool { return applied == i+1 }, cr, sr)
	}
	ordinary := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/health"}}
	if _, _, err := clients[0].Stream().Connection().Request(ordinary, true); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return body == "ok" && returns == 3 && delivered[1].id == 17 }, cr, sr)
	if delivered[0].id != 0 || delivered[1] != (editReply{17, 11}) || owed[0] != (editReply{17, 10}) {
		t.Fatal("isolation", owed, delivered)
	}
	parked := steps
	binding.Wake()
	for range 8 {
		if err := sr.Poll(); err != nil && err != iox.ErrWouldBlock {
			t.Fatal(err)
		}
	}
	if parked != steps || owed[0].id == 0 {
		t.Fatal("binding wake ran the application")
	}
	grant[0] = true
	q.signal(0, 1)
	if err := work.Wake(); err != nil {
		t.Fatal(err)
	}
	pollNative(t, func() bool { return returns == 4 && delivered[0].id == 17 }, sr, cr)
	if delivered[0] != (editReply{17, 10}) || applied != 2 || steps != parked+1 || owed != ([2]editReply{}) || tickets != ([2]zws.Ticket{}) {
		t.Fatal("retry", delivered, applied, steps-parked)
	}
	for _, s := range clients {
		if err := s.Close(zws.CloseNormal, nil, time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	pollNative(t, func() bool { return closed == 4 }, cr, sr)
}
