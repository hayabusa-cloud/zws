// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zh2/route"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

// END_STREAM can arrive while the authorized response is waiting for
// admission. The server must release the reservation without publishing it.
func TestOpeningEndsBeforeResponse(t *testing.T) {
	for _, tc := range []struct {
		name        string
		kind, flags uint8
	}{
		{"data", zh2.FrameData, zh2.FlagEndStream},
		{"trailers", zh2.FrameHeaders, zh2.FlagEndStream | zh2.FlagEndHeaders},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var allowed bool
			var accepted, failed int
			var session wsurex.Session
			var pending zh2.StreamRef
			p := newPair(t, wsurex.Options{Sessions: 1}, wsurex.Options{
				Sessions: 1,
				Accept: func(r zh2.StreamRef, h []zh2.Header) (string, error) {
					accepted++
					pending = r
					return accept(r, h)
				},
				OnOpen: func(s wsurex.Session) { session = s },
				OnOpenError: func(r zh2.StreamRef, err error) {
					if r != pending || err != wsurex.ErrOpening {
						t.Fatal("wrong reservation or cause", r.ID(), err)
					}
					failed++
				},
			}, zh2.Options{Check: func(e zh2.Event) error {
				if !allowed && e.Frontier == zh2.SendHeadersFrontier {
					return iox.ErrWouldBlock
				}
				return nil
			}})
			p.open(t)
			if !pending.Valid() || session != (wsurex.Session{}) || failed != 0 {
				t.Fatal("response should still be waiting")
			}
			var wire [9]byte
			n := zh2.EncodeFrame(wire[:], tc.kind, tc.flags, pending.ID(), nil)
			if used, err := p.server.Input(wire[:n], 1); used != len(wire) || iox.IsFailure(err) {
				t.Fatal("end", used, err)
			}
			allowed = true
			if err := p.pump(); err != nil || accepted != 1 || failed != 1 || session != (wsurex.Session{}) {
				t.Fatal("pending opening survived its end", err, accepted, failed)
			}
			p.open(t)
			if accepted != 2 || failed != 1 || !session.Valid() {
				t.Fatal("session capacity was not restored", accepted, failed)
			}
			if err := session.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil || session.Valid() {
				t.Fatal("replacement did not close", err)
			}
		})
	}
}

// Count both kinds of request on the same HTTP/2 connection.
func TestOpeningRouteMiddleware(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprint("shared=", shared), func(t *testing.T) {
			var err error
			var client wsurex.Session
			gateHTTP, gateWS, ordinary, accepts, opened := 0, 0, 0, 0, 0
			p := &pair{now: time.Unix(100, 0)}
			p.a, err = wsurex.New(wsopts(wsurex.Options{OnOpen: func(s wsurex.Session) { client = s }}))
			if err != nil {
				t.Fatal(err)
			}
			p.b, err = wsurex.New(wsurex.Options{Accept: func(r zh2.StreamRef, h []zh2.Header) (string, error) { accepts++; return accept(r, h) }, OnOpen: func(s wsurex.Session) { opened++ }})
			if err != nil {
				t.Fatal(err)
			}
			ca, err := p.a.Wrap(zh2.Options{OnComplete: returnTicket})
			if err != nil {
				t.Fatal(err)
			}
			gate := func(next route.Handler) route.Handler {
				return func(r zh2.StreamRef, tg route.Target, end bool) {
					if tg.Form() == route.ExtendedConnect && tg.Protocol() == "websocket" {
						gateWS++
					} else {
						gateHTTP++
					}
					next(r, tg, end)
				}
			}
			other := route.Handler(func(r zh2.StreamRef, tg route.Target, end bool) {
				if tg.Method() != "GET" || tg.RawPath() != "/health" || !end {
					t.Fatal("non-HTTP fallback")
				}
				ordinary++
				if _, err := r.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
					t.Fatal(err)
				}
			})
			if !shared {
				other = route.Apply(other, gate)
			}
			cb, err := p.b.Wrap(zh2.Options{OnHeaders: other.Wrap(nil), OnComplete: returnTicket})
			if err != nil {
				t.Fatal(err)
			}
			if shared {
				forward := cb.OnHeaders
				terminal := route.Handler(func(r zh2.StreamRef, target route.Target, end bool) { forward(r, target.Fields(), end) })
				cb.OnHeaders = route.Apply(terminal, gate).Wrap(forward)
			}
			if err := p.start(ca, cb); err != nil {
				t.Fatal(err)
			}
			p.open(t)
			if !client.Valid() {
				t.Fatal("client did not open")
			}
			_, _, err = p.client.Request([]zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/health"}}, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if err := client.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			want := 0
			if shared {
				want = 1
			}
			if gateHTTP != 1 || gateWS != want || ordinary != 1 || accepts != 1 || opened != 1 || client.Valid() {
				t.Fatal("wrong counts or session state")
			}
		})
	}
}

// A common header policy can end a request before the WebSocket binding
// sees it. The policy owns its response and the fallback for a full cell.
func TestOpeningPolicyDenial(t *testing.T) {
	var client wsurex.Session
	var accepts, failures, opened, closed, returned, resets int
	p := &pair{now: time.Unix(100, 0)}
	var err error
	p.a, err = wsurex.New(wsopts(wsurex.Options{
		OnOpen:      func(s wsurex.Session) { client = s; opened++ },
		OnOpenError: func(zh2.StreamRef, error) { failures++ },
	}))
	if err != nil {
		t.Fatal(err)
	}
	p.b, err = wsurex.New(wsurex.Options{
		Accept:      func(r zh2.StreamRef, h []zh2.Header) (string, error) { accepts++; return accept(r, h) },
		OnOpenError: func(zh2.StreamRef, error) { t.Fatal("unowned rejection") },
		Core:        zws.Options{OnClose: func(_ *zws.Conn, _ error) { closed++ }},
	})
	if err != nil {
		t.Fatal(err)
	}
	ca, err := p.a.Wrap(zh2.Options{OnComplete: returnTicket})
	if err != nil {
		t.Fatal(err)
	}
	var blocked bool
	var denied, overflow zh2.StreamRef
	var response zh2.Ticket
	cb, err := p.b.Wrap(zh2.Options{
		Check: func(e zh2.Event) error {
			if blocked && e.Frontier == zh2.SendHeadersFrontier && e.Headers[0].Value == "403" {
				return iox.ErrWouldBlock
			}
			return nil
		},
		OnComplete: func(tk zh2.Ticket) {
			if tk != response || tk.Return() != nil {
				t.Fatal("wrong refusal ticket")
			}
			returned++
		},
		OnReset: func(r zh2.StreamRef, _ uint32) {
			if r != overflow && r != denied {
				t.Fatal("wrong stream reset")
			}
			resets++
		},
		OnData: func(r zh2.StreamRef, _ zh2.DataChunk, _ bool) {
			if r != denied {
				t.Fatal("unexpected data")
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	refuse := func() error {
		tk, e := denied.SendConnectResponse("403", true)
		if e == nil {
			response = tk
		}
		return e
	}
	forward := cb.OnHeaders
	cb.OnHeaders = func(r zh2.StreamRef, h []zh2.Header, end bool) {
		if !blocked {
			forward(r, h, end)
			return
		}
		if denied != (zh2.StreamRef{}) {
			overflow = r
			if err := r.Reset(zh2.ErrCodeCancel); err != nil {
				t.Fatal(err)
			}
			return
		}
		denied = r
		if err := refuse(); err != iox.ErrWouldBlock || response != (zh2.Ticket{}) {
			t.Fatal("expected blocked refusal", err)
		}
	}
	if err := p.start(ca, cb); err != nil {
		t.Fatal(err)
	}
	p.open(t)
	old := client
	blocked = true
	p.open(t)
	p.open(t)
	if opened != 1 || accepts != 1 || failures != 1 || resets != 1 || returned != 0 || !old.Valid() {
		t.Fatal("policy ownership", opened, accepts, failures, resets, returned)
	}
	blocked = false
	if err := refuse(); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || returned != 1 || failures != 2 || !old.Valid() || closed != 0 || client != old {
		t.Fatal("refusal completion", err, returned, failures, closed)
	}
	if err := old.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil || p.pump() != nil || closed != 1 {
		t.Fatal("sibling", err)
	}
}

// Keep the first tunnel live throughout both refusals.
func TestOpeningReservationRollback(t *testing.T) {
	type record struct {
		pending zh2.StreamRef
		live    wsurex.Session
	}
	var rows [2]record
	var client wsurex.Session
	var attempts, published, released, refused, peerErrors int
	var deniedStream zh2.StreamRef
	var localReason error
	denied := errors.New("unavailable role")
	p := newPair(t, wsurex.Options{
		Sessions:    2,
		OnOpen:      func(s wsurex.Session) { client = s },
		OnOpenError: func(zh2.StreamRef, error) { peerErrors++ },
	}, wsurex.Options{
		Sessions: 1,
		Accept: func(h zh2.StreamRef, headers []zh2.Header) (string, error) {
			attempts++
			if attempts == 3 || attempts == 4 {
				deniedStream = h
				localReason = denied
				if attempts == 4 {
					localReason = iox.ErrWouldBlock
				}
				return "", localReason
			}
			for i := range rows {
				if rows[i] == (record{}) {
					rows[i].pending = h
					return accept(h, headers)
				}
			}
			t.Fatal("unexpected application exhaustion")
			return "", denied
		},
		OnOpen: func(g wsurex.Session) {
			if !g.Valid() {
				t.Fatal("invalid publication")
			}
			for i := range rows {
				if rows[i].pending == g.Stream() {
					rows[i] = record{live: g}
					published++
					return
				}
			}
			t.Fatal("missing reservation")
		},
		OnOpenError: func(h zh2.StreamRef, err error) {
			for i := range rows {
				if rows[i].pending == h {
					if !iox.IsWouldBlock(err) || i != 1 {
						t.Fatalf("wrong lease %d, error %v", i, err)
					}
					rows[i] = record{}
					released++
					return
				}
			}
			if h != deniedStream || err != wsurex.ErrOpening {
				t.Fatal("unexpected unreserved refusal", err)
			}
			refused++
		},
	}, zh2.Options{})
	p.open(t)
	old := rows[0].live
	p.open(t)
	p.open(t)
	p.open(t)
	if !old.Valid() || old != rows[0].live || rows[1] != (record{}) || attempts != 4 || published != 1 || released != 1 || refused != 2 || peerErrors != 3 {
		t.Fatal(attempts, published, released, refused, peerErrors)
	}
	if err := client.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || old.Valid() {
		t.Fatal("close", err)
	}
	rows[0] = record{}
	p.open(t)
	if !rows[0].live.Valid() || rows[0].live == old || published != 2 || attempts != 5 {
		t.Fatal("lost slot")
	}
	if err := client.Close(zws.CloseNormal, nil, p.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || rows[0].live.Valid() {
		t.Fatal("second close", err)
	}
}
