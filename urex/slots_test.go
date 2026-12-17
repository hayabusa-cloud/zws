// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

func provisionSessions(n int) wsurex.Options {
	return wsurex.Options{Sessions: n, InputBytes: 64, Core: zws.Options{
		Commands: 1, ChunkBytes: 64, SendBytes: 64, MaxMessage: 64,
	}}
}

// Leave a hole spanning a whole word. A new session in the first slot
// must still get its turn before the survivor at the far end.
func TestSessionSparseOrder(t *testing.T) {
	const last = 128
	var clients []wsurex.Session
	var received []byte
	client, server := provisionSessions(last+1), provisionSessions(last+1)
	client.OnOpen = func(s wsurex.Session) { clients = append(clients, s) }
	server.Accept = accept
	server.Core.AssemblyBytes = 64
	server.Core.OnMessage = func(_ *zws.Conn, m zws.Message) { received = append(received, m.Payload...) }
	parent := zh2.Options{Streams: last + 1}
	p := newPairWithParents(t, client, server, parent, parent)
	for range last + 1 {
		p.open(t)
	}
	first := clients[0].Core()
	if _, ok := p.b.Session(first); ok {
		t.Fatal("foreign core matched a server slot")
	}
	for _, s := range clients[:last] {
		if err := s.Stream().Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
		if err := p.pump(); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := p.a.Session(first); ok {
		t.Fatal("unpublished slot matched a retired session")
	}
	p.open(t)
	survivor, replacement := clients[last], clients[last+1]
	if replacement.Core() != first || clients[0].Valid() || !survivor.Valid() {
		t.Fatal("unexpected session reuse")
	}
	if s, ok := p.a.Session(first); !ok || s != replacement {
		t.Fatal("missing replacement session")
	}
	if s, ok := p.a.Session(survivor.Core()); !ok || s != survivor {
		t.Fatal("missing surviving session")
	}
	late, err := survivor.Send(zws.OpBinary, []byte{2})
	if err != nil {
		t.Fatal(err)
	}
	early, err := replacement.Send(zws.OpBinary, []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || early.Return() != nil || late.Return() != nil || !bytes.Equal(received, []byte{1, 2}) {
		t.Fatalf("delivery order %v, pump error %v", received, err)
	}
}

// A completion in slot zero opens and resets the free slot between two
// established sessions. The same pass must collect that opening ticket.
func TestSessionOpeningDuringCollection(t *testing.T) {
	var p *pair
	var clients []wsurex.Session
	var withdrawn int
	client, server := provisionSessions(65), provisionSessions(65)
	client.OnOpen = func(s wsurex.Session) { clients = append(clients, s) }
	client.Core.OnComplete = func(tk zws.Ticket) {
		if err := tk.Return(); err != nil {
			t.Fatal(err)
		}
		r, err := p.a.Open(p.client, request)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
		withdrawn++
	}
	server.Accept = accept
	p = newPair(t, client, server, zh2.Options{})
	for range 3 {
		p.open(t)
	}
	if err := clients[1].Stream().Reset(zh2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if _, err := clients[0].Send(zws.OpBinary, []byte{1}); err != nil {
		t.Fatal(err)
	}
	p.a.Step(p.now, false)
	flushParent(t, p.client, p.server)
	state := p.a.Step(p.now, false)
	if withdrawn != 1 || state.Ready || !state.Deadline.IsZero() || !clients[2].Valid() {
		t.Fatalf("withdrawn %d, state %+v", withdrawn, state)
	}
}

// Hold enough requests to cross a summary boundary. Expiry completes
// each opening ticket synchronously, after its collection turn.
func TestSessionOpeningSweep(t *testing.T) {
	const n = 4097
	client := provisionSessions(n)
	client.OpenTimeout = time.Second
	var expired int
	client.OnOpenError = func(_ zh2.StreamRef, err error) {
		if err != zws.ErrDeadline {
			t.Fatal(err)
		}
		expired++
	}
	p := newPairWithParents(t, client, provisionSessions(1),
		zh2.Options{Streams: n, Commands: n, CommandBytes: 512, HeaderBytes: 512, HeaderFields: 16},
		zh2.Options{Streams: n})
	for i := range n {
		if _, err := p.a.Open(p.client, request); err != nil {
			t.Fatalf("opening %d: %v", i, err)
		}
	}
	if _, err := p.a.Open(p.client, request); err != iox.ErrWouldBlock {
		t.Fatalf("full table returned %v", err)
	}
	due := p.now.Add(time.Second)
	if state := p.a.Step(p.now, false); state.Ready || !state.Deadline.Equal(due) {
		t.Fatal(state)
	}
	if state := p.a.Step(due, false); !state.Ready || expired != n {
		t.Fatalf("expired %d, state %+v", expired, state)
	}
	if state := p.a.Step(due, true); !state.Retired || state.Ready || !state.Deadline.IsZero() {
		t.Fatalf("pending opening after collection: %+v", state)
	}
}

func BenchmarkSessionLookup(b *testing.B) {
	for _, n := range []int{1, 32, 512} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			client, server := provisionSessions(n), provisionSessions(n)
			var last wsurex.Session
			server.Accept = accept
			server.OnOpen = func(s wsurex.Session) { last = s }
			parent := zh2.Options{Streams: n}
			p := newPairWithParents(b, client, server, parent, parent)
			for range n {
				p.open(b)
			}
			core := last.Core()
			b.ReportAllocs()
			for b.Loop() {
				if got, ok := p.b.Session(core); !ok || got != last {
					b.Fatal("session lookup failed")
				}
			}
		})
	}
}

// Drive only the two HTTP/2 parents. No WebSocket service turn or tunnel
// setup belongs to the measured request.
func BenchmarkOrdinaryHTTP2(b *testing.B) {
	for _, tc := range []struct {
		name        string
		slots, live int
	}{
		{"empty-32", 32, 0},
		{"empty-4096", 4096, 0},
		{"shared-4096", 4096, 128},
	} {
		b.Run(tc.name, func(b *testing.B) {
			get := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
				{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
			reply := []zh2.Header{{Name: ":status", Value: "204"}}
			var responses int
			client := zh2.Options{Streams: 129, OnHeaders: func(_ zh2.StreamRef, h []zh2.Header, end bool) {
				if !end || h[0].Value != "204" {
					b.Fatal("unexpected response")
				}
				responses++
			}}
			server := zh2.Options{Streams: 129, OnHeaders: func(r zh2.StreamRef, _ []zh2.Header, _ bool) {
				if _, err := r.SendHeaders(reply, true); err != nil {
					b.Fatal(err)
				}
			}}
			ws := provisionSessions(tc.slots)
			ws.Accept = accept
			p := newPairWithParents(b, provisionSessions(tc.slots), ws, client, server)
			for range tc.live {
				p.open(b)
			}
			b.ReportAllocs()
			for b.Loop() {
				responses = 0
				if _, _, err := p.client.Request(get, true); err != nil {
					b.Fatal(err)
				}
				if sent, err := transport(p.client, p.server); !sent || err != nil {
					b.Fatal("request", sent, err)
				}
				if sent, err := transport(p.server, p.client); !sent || err != nil || responses != 1 {
					b.Fatal("response", sent, err, responses)
				}
			}
		})
	}
}
