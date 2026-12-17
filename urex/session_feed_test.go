// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"testing"
	"time"

	"code.hybscloud.com/kont"
	"code.hybscloud.com/sess"
	"code.hybscloud.com/takt"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

// A read-only feed uses nonzero items and an explicit zero end marker.
// One item can wait for a consumer. Cancelling a wait preserves the item.
type feed struct {
	session             wsurex.Session
	wait                *kont.Suspension[byte]
	item                byte
	end, finished, lost bool
}

func (f *feed) push(m zws.Message) bool {
	if m.Opcode != zws.OpBinary || len(m.Payload) != 1 || f.end || f.lost {
		return false
	}
	v := m.Payload[0]
	if v == 0 {
		f.end = true
		return true
	}
	if f.item != 0 {
		return false
	}
	f.item = v
	return true
}

func (f *feed) next() {
	if f.wait != nil || f.finished {
		panic("invalid feed wait")
	}
	_, f.wait = takt.Step(sess.ExprRecvBind(sess.ExprCloseDone[byte]))
}

func (f *feed) cancel() {
	f.wait.Discard()
	f.wait = nil
}

func (f *feed) take() (byte, bool) {
	if f.wait == nil || f.item == 0 && !f.end {
		return 0, false
	}
	v := f.item
	f.item = 0
	f.finished = v == 0
	_, end := f.wait.Resume(v)
	f.wait = nil
	got, next := end.Resume(struct{}{})
	if next != nil || got != v {
		panic("feed result")
	}
	return got, true
}

func TestSessionFeed(t *testing.T) {
	for _, mode := range []string{"ordered", "overflow", "loss"} {
		t.Run(mode, func(t *testing.T) {
			var streams [2]feed
			var peers [2]wsurex.Session
			var n, m int
			var binding *wsurex.Binding
			var overloaded bool
			p := newPair(t, wsurex.Options{Sessions: 2, OnOpen: func(s wsurex.Session) { streams[n].session = s; n++ },
				Core: zws.Options{AssemblyBytes: 8, OnMessage: func(c *zws.Conn, msg zws.Message) {
					s, ok := binding.Session(c)
					if !ok {
						t.Fatal("stale feed")
					}
					for i := range streams {
						f := &streams[i]
						if f.session != s {
							continue
						}
						if !f.push(msg) {
							overloaded = true
							c.Abort(zws.ErrBufferFull)
						}
						return
					}
					t.Fatal("wrong feed")
				}, OnClose: func(_ *zws.Conn, err error) {
					if err != nil {
						for i := range streams {
							if !streams[i].session.Valid() {
								streams[i].lost = true
							}
						}
					}
				}}}, wsurex.Options{Sessions: 2, Accept: accept, OnOpen: func(s wsurex.Session) { peers[m] = s; m++ }}, zh2.Options{})
			binding = p.a
			p.open(t)
			p.open(t)
			send := func(i int, item byte) zws.Ticket {
				t.Helper()
				tk, err := peers[i].Send(zws.OpBinary, []byte{item})
				if err != nil {
					t.Fatal(err)
				}
				if err := p.pump(); err != nil {
					t.Fatal(err)
				}
				if r, ok := tk.Observe(); !ok || !r.Done {
					t.Fatal("feed completion", r)
				}
				return tk
			}
			release := func(tk zws.Ticket) {
				t.Helper()
				if err := tk.Return(); err != nil {
					t.Fatal(err)
				}
			}
			check := func(f *feed, want byte) {
				t.Helper()
				if v, ok := f.take(); !ok || v != want || f.wait != nil {
					t.Fatal("feed", v, ok)
				}
				if _, ok := f.take(); ok {
					t.Fatal("duplicate feed item")
				}
			}
			f := &streams[0]
			first := send(0, 11)
			switch mode {
			case "ordered":
				f.next()
				check(f, 11)
				f.next()
				old := f.wait
				f.cancel()
				release(send(0, 12))
				release(send(0, 0))
				if _, _, ok := old.TryResume(byte(12)); ok {
					t.Fatal("cancelled wait resumed")
				}
				f.next()
				check(f, 12)
				f.next()
				check(f, 0)
				if !f.finished || !f.session.Valid() {
					t.Fatal("end closed transport")
				}
				if err := f.session.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
					t.Fatal(err)
				}
			case "overflow":
				release(send(0, 12))
				if !overloaded || f.session.Valid() {
					t.Fatal("missing child overload")
				}
				f.next()
				check(f, 11)
			case "loss":
				p.client.Abort(zh2.ErrClosed)
				p.client.NotifyClosed()
				p.server.Abort(zh2.ErrClosed)
				p.server.NotifyClosed()
				p.a.Step(p.now, true)
				if !f.lost || f.end {
					t.Fatal("loss reported as end")
				}
				f.next()
				check(f, 11)
				release(first)
				if !p.b.Step(p.now, true).Retired {
					t.Fatal("held command")
				}
				return
			}
			if err := p.pump(); err != nil || f.session.Valid() {
				t.Fatal("close", err)
			}
			streams[1].next()
			release(send(1, 21))
			check(&streams[1], 21)
			release(first)
			if err := peers[1].Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil || peers[1].Valid() {
				t.Fatal("sibling", err)
			}
		})
	}
}
