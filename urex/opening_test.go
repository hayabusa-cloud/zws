// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/internal/testalloc"
	wsurex "code.hybscloud.com/zws/urex"
)

func TestBindingConfiguration(t *testing.T) {
	for _, opts := range []wsurex.Options{
		{Sessions: 1 << 16},
		{Sessions: 1, Core: zws.Options{MaxMessage: 4, AssemblyBytes: 8}},
	} {
		if b, err := wsurex.New(opts); b != nil || err != zws.ErrOptions {
			t.Fatalf("invalid capacity returned binding %p, error %v", b, err)
		}
	}
	b, err := wsurex.New(wsurex.Options{Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	o, err := b.Wrap(zh2.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Wrap(o); err != zws.ErrTransition {
		t.Fatal("wrapped the same parent twice", err)
	}
	client, err := zh2.NewConn(zh2.ClientRole, o)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Open(client, request); err != zws.ErrOptions {
		t.Fatal("opened a client without a mask provider", err)
	}
}

func TestBindingRejectsSecondOwner(t *testing.T) {
	b, err := wsurex.New(wsurex.Options{Sessions: 1})
	if err != nil {
		t.Fatal(err)
	}
	opts := roleParent(1)
	opts.Core, err = b.Wrap(opts.Core)
	if err != nil {
		t.Fatal(err)
	}
	first, err := h2urex.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := h2urex.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	b.Middleware(first)
	defer func() {
		if recover() == nil {
			t.Fatal("one session table mounted on two parents")
		}
	}()
	b.Middleware(second)
}

func TestOpeningCapacityRestoredAfterRefusal(t *testing.T) {
	var client, server wsurex.Session
	var rejected error
	oversize := strings.Repeat("a", 1025)
	headers := slices.Clone(request)
	headers[len(headers)-1].Value = oversize
	p := newPair(t, wsurex.Options{
		Sessions: 1, OnOpen: func(s wsurex.Session) { client = s },
	}, wsurex.Options{
		Sessions: 1, OnOpen: func(s wsurex.Session) { server = s },
		Accept: func(r zh2.StreamRef, hs []zh2.Header) (string, error) {
			for _, h := range hs {
				if h.Name == "sec-websocket-protocol" && h.Value == oversize {
					return oversize, nil
				}
			}
			return accept(r, hs)
		},
		OnOpenError: func(_ zh2.StreamRef, err error) { rejected = err },
	}, zh2.Options{})
	if _, err := p.a.Open(p.client, headers); err != wsurex.ErrOpening {
		t.Fatalf("large local offer returned %v", err)
	}
	// A peer without the local offer limit can still send a long name.
	if _, _, err := p.client.Request(headers, false); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || rejected != wsurex.ErrOpening || server.Valid() {
		t.Fatalf("peer request returned %v, refusal %v, published %v", err, rejected, server.Valid())
	}
	p.open(t)
	if !client.Valid() || !server.Valid() || string(client.Subprotocol()) != "chat" || string(server.Subprotocol()) != "chat" {
		t.Fatal("refusal consumed the only slot or left part of the previous offer")
	}
	if r, err := p.a.Open(p.client, headers); r.Valid() || err != wsurex.ErrOpening {
		t.Errorf("oversized offer with no free slot returned %v", err)
	}
	rejected = nil
	if _, _, err := p.client.Request(headers, false); err != nil {
		t.Fatal(err)
	}
	if err := p.pump(); err != nil || rejected != wsurex.ErrOpening || !server.Valid() {
		t.Fatalf("oversized selection with no free slot returned %v, refusal %v", err, rejected)
	}
}

func TestOpeningRequestGuard(t *testing.T) {
	var client wsurex.Session
	var opens int
	refusal := fmt.Errorf("request guard: %w", iox.ErrMore)
	p := newPairWithParents(t, wsurex.Options{
		Sessions: 1, OpenTimeout: time.Second,
		OnOpen:      func(s wsurex.Session) { client = s; opens++ },
		OnOpenError: func(_ zh2.StreamRef, err error) { t.Fatal(err) },
	}, wsurex.Options{Accept: accept}, zh2.Options{Check: func(e zh2.Event) error {
		if e.Frontier == zh2.RequestFrontier {
			return refusal
		}
		return nil
	}}, zh2.Options{})

	if r, err := p.a.Open(p.client, request); r != (zh2.StreamRef{}) || err != refusal {
		t.Fatalf("refused opening returned stream %v, error %v", r, err)
	}
	if state := p.a.Step(p.now, false); state.Ready || !state.Deadline.IsZero() {
		t.Fatalf("refused opening scheduled work %+v", state)
	}
	// Restoring permission alone cannot submit a caller-owned request.
	refusal = nil
	p.now = p.now.Add(2 * time.Second)
	if err := p.pump(); err != nil || opens != 0 {
		t.Fatalf("before retry got %d opens, error %v", opens, err)
	}
	p.open(t)
	if opens != 1 || !client.Valid() || client.Stream().ID() != 1 {
		t.Fatalf("retry got %d opens on stream %d", opens, client.Stream().ID())
	}
}

func TestOpeningExpiryCollection(t *testing.T) {
	for _, tc := range []struct {
		name            string
		slots, commands int
		borrow          bool
	}{
		{"session", 1, 2, false},
		{"command", 2, 1, false},
		{"borrowed", 1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failures := 0
			p := newPairWithParents(t, wsurex.Options{
				Sessions: tc.slots, OpenTimeout: time.Second,
				OnOpenError: func(r zh2.StreamRef, err error) {
					if r.ID() != 1 || err != zws.ErrDeadline {
						t.Fatalf("expired stream %d, error %v", r.ID(), err)
					}
					failures++
				},
			}, wsurex.Options{Sessions: 1, Accept: accept}, zh2.Options{Commands: tc.commands}, zh2.Options{})
			first, err := p.a.Open(p.client, request)
			if err != nil {
				t.Fatal(err)
			}
			start := p.a.Step(p.now, false)
			if start.Ready || !start.Deadline.Equal(p.now.Add(time.Second)) {
				t.Fatalf("waiting for response: %+v", start)
			}
			var out zh2.Output
			if tc.borrow {
				out, err = p.client.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
			}
			// No external wake hooks. A queued request completes inside Reset.
			// A prepared request still needs the transport to release its borrow.
			expired := p.a.Step(start.Deadline, false)
			wantReady := !tc.borrow
			if expired.Ready != wantReady || !expired.Deadline.IsZero() || failures != 1 {
				t.Fatalf("expiry: %+v, failures %d", expired, failures)
			}
			if tc.borrow {
				if _, err := p.a.Open(p.client, request); err != iox.ErrWouldBlock {
					t.Fatalf("reused borrowed opening: %v", err)
				}
				if ready, err := out.Ready(); ready || err != zh2.ErrStreamReset {
					t.Fatalf("withdrawn opening: ready %v, error %v", ready, err)
				}
				if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			if idle := p.a.Step(start.Deadline, false); idle.Ready || !idle.Deadline.IsZero() || first.Valid() {
				t.Fatalf("after collection: %+v, stream live %v", idle, first.Valid())
			}
			if _, err := p.client.NextOutput(); err != iox.ErrWouldBlock {
				t.Fatalf("unexpected output for unsent opening: %v", err)
			}
			next, err := p.a.Open(p.client, request)
			if err != nil || next.ID() != 3 || failures != 1 {
				t.Fatalf("next stream %d, error %v, failures %d", next.ID(), err, failures)
			}
		})
	}
}

// The input callback runs after Step has selected its work. Do not move
// the new CONNECT requests to the wire or supply an external wake.
func TestOpeningFromMessage(t *testing.T) {
	for _, tc := range []struct {
		name  string
		slots int
		want  error
	}{
		{"wait", 3, zws.ErrDeadline},
		{"reset", 3, zws.ErrAbnormal},
		{"full", 1, iox.ErrWouldBlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const limit = time.Second
			var p *pair
			var server wsurex.Session
			var callbacks, failures int
			p = newPair(t, wsurex.Options{
				Sessions: tc.slots, Quantum: 1, OpenTimeout: limit,
				Core: zws.Options{OnChunk: func(*zws.Conn, zws.Chunk) {
					callbacks++
					for range 2 {
						r, err := p.a.Open(p.client, request)
						if tc.want == iox.ErrWouldBlock {
							if err != tc.want {
								t.Fatalf("full binding: %v", err)
							}
							return
						}
						if err != nil {
							t.Fatalf("callback admission: %v", err)
						}
						if tc.want == zws.ErrAbnormal {
							if err := r.Reset(zh2.ErrCodeCancel); err != nil {
								t.Fatal(err)
							}
						}
					}
				}},
				OnOpenError: func(_ zh2.StreamRef, err error) {
					if err != tc.want {
						t.Fatalf("opening error %v, want %v", err, tc.want)
					}
					failures++
				},
			}, wsurex.Options{
				Sessions: 1, Accept: accept, OnOpen: func(s wsurex.Session) { server = s },
			}, zh2.Options{})
			p.open(t)
			ticket, err := server.Send(zws.OpBinary, []byte{1})
			if err != nil {
				t.Fatal(err)
			}
			p.b.Step(p.now, false)
			flushParent(t, p.server, p.client)
			p.b.Step(p.now, false)
			if err := ticket.Return(); err != nil || callbacks != 0 {
				t.Fatal("expected buffered input", callbacks, err)
			}
			state := p.a.Step(p.now, false)
			if callbacks != 1 {
				t.Fatalf("message callbacks %d", callbacks)
			}
			if tc.want == iox.ErrWouldBlock {
				if state.Ready || !state.Deadline.IsZero() || failures != 0 {
					t.Fatalf("refusal scheduled work: %+v, failures %d", state, failures)
				}
				return
			}
			if tc.want == zws.ErrDeadline {
				if state.Ready || !state.Deadline.Equal(p.now.Add(limit)) || failures != 0 {
					t.Fatalf("pending openings: %+v, failures %d", state, failures)
				}
				p.now = state.Deadline
				state = p.a.Step(p.now, false)
			}
			if !state.Ready || !state.Deadline.IsZero() || failures != 2 {
				t.Fatalf("after cancellation: %+v, failures %d", state, failures)
			}
			if idle := p.a.Step(p.now, false); idle.Ready || !idle.Deadline.IsZero() || failures != 2 {
				t.Fatalf("after collection: %+v, failures %d", idle, failures)
			}
			for range 2 {
				if _, err := p.a.Open(p.client, request); err != nil {
					t.Fatalf("opening slot not released: %v", err)
				}
			}
		})
	}
}

func TestOpeningWakesOnlyAfterAdmission(t *testing.T) {
	var session wsurex.Session
	var wakes, opens, failures, closes int
	p := newPairWithParents(t, wsurex.Options{Sessions: 1,
		OnOpen:      func(s wsurex.Session) { session = s; opens++ },
		OnOpenError: func(zh2.StreamRef, error) { failures++ },
		Core:        zws.Options{Wake: func() { wakes++ }, OnClose: func(*zws.Conn, error) { closes++ }},
	}, wsurex.Options{Accept: accept}, zh2.Options{Commands: 1}, zh2.Options{})
	if wakes != 0 {
		t.Errorf("provisioning an idle session issued %d wakes", wakes)
	}
	first, _, err := p.client.Request([]zh2.Header{
		{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
		{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"},
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	before := wakes
	for range 3 {
		if r, err := p.a.Open(p.client, request); r != (zh2.StreamRef{}) || err != iox.ErrWouldBlock {
			t.Fatalf("at parent capacity: stream=%d err=%v", r.ID(), err)
		}
	}
	if wakes != before || opens != 0 || failures != 0 || closes != 0 {
		t.Errorf("refusals issued %d wakes, %d opens, %d failures, %d closes", wakes-before, opens, failures, closes)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	p.open(t)
	if session.Stream().ID() != first.ID()+2 || opens != 1 {
		t.Fatalf("after capacity returned: stream=%d opens=%d", session.Stream().ID(), opens)
	}
	before = wakes
	ticket, err := session.Send(zws.OpText, []byte("ok"))
	if err != nil || wakes == before {
		t.Fatalf("established send: wakes=%d err=%v", wakes-before, err)
	}
	if err := p.pump(); err != nil {
		t.Fatal(err)
	}
	if err := ticket.Return(); err != nil {
		t.Fatal(err)
	}
}

func TestRejectedOpeningOwnsReset(t *testing.T) {
	for _, tc := range []struct {
		name           string
		full           bool
		selectProtocol func(zh2.StreamRef, []zh2.Header) (string, error)
		want           error
	}{
		{"policy refusal", false, func(zh2.StreamRef, []zh2.Header) (string, error) { return "", wsurex.ErrOpening }, wsurex.ErrOpening},
		{"unoffered protocol", false, func(zh2.StreamRef, []zh2.Header) (string, error) { return "absent", nil }, wsurex.ErrOpening},
		{"session pool full", true, accept, iox.ErrWouldBlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ordinary, clientFailure, serverFailure zh2.StreamRef
			var existing wsurex.Session
			var resets []zh2.StreamRef
			clientErrors, serverErrors := 0, 0
			p := newPair(t, wsurex.Options{
				Sessions: 2,
				OnOpen:   func(s wsurex.Session) { existing = s },
				OnOpenError: func(r zh2.StreamRef, err error) {
					clientErrors++
					clientFailure = r
					if err != zws.ErrAbnormal {
						t.Errorf("client opening error = %v", err)
					}
				},
			}, wsurex.Options{
				Sessions: 1,
				Accept:   tc.selectProtocol,
				OnOpenError: func(r zh2.StreamRef, err error) {
					serverErrors++
					serverFailure = r
					if err != tc.want {
						t.Errorf("server opening error = %v, want %v", err, tc.want)
					}
					if err := ordinary.Reset(zh2.ErrCodeCancel); err != nil {
						t.Fatal(err)
					}
				},
			}, zh2.Options{
				OnHeaders: func(r zh2.StreamRef, _ []zh2.Header, _ bool) { ordinary = r },
				OnReset: func(r zh2.StreamRef, code uint32) {
					if code != zh2.ErrCodeCancel {
						t.Errorf("ordinary reset code = %d", code)
					}
					resets = append(resets, r)
				},
			})
			if tc.full {
				p.open(t)
			}
			get := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
				{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
			if _, _, err := p.client.Request(get, true); err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil || !ordinary.Valid() {
				t.Fatalf("ordinary stream live = %t, err = %v", ordinary.Valid(), err)
			}
			opening, err := p.a.Open(p.client, request)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if clientErrors != 1 || serverErrors != 1 || clientFailure != opening ||
				serverFailure.Connection() != p.server || serverFailure.ID() != opening.ID() {
				t.Fatalf("opening %d: client errors %d on %d, server errors %d on %d",
					opening.ID(), clientErrors, clientFailure.ID(), serverErrors, serverFailure.ID())
			}
			if len(resets) != 1 || resets[0] != ordinary {
				t.Errorf("HTTP reset handler got %d callbacks, want one for stream %d", len(resets), ordinary.ID())
			}
			if existing.Valid() != tc.full {
				t.Error("unexpected established WebSocket after opening refusal")
			}
		})
	}
}

func TestSessionSubprotocol(t *testing.T) {
	var client, server wsurex.Session
	var choice string
	check := func(s wsurex.Session) {
		t.Helper()
		p := s.Subprotocol()
		if !s.Valid() || string(p) != choice || cap(p) != len(p) || (p == nil) != (choice == "") {
			t.Fatalf("live=%v protocol=%q capacity=%d, want %q", s.Valid(), p, cap(p), choice)
		}
	}
	p := newPair(t, wsurex.Options{Sessions: 1, OnOpen: func(s wsurex.Session) {
		check(s)
		client = s
	}}, wsurex.Options{Sessions: 1,
		Accept: func(zh2.StreamRef, []zh2.Header) (string, error) { return choice, nil },
		OnOpen: func(s wsurex.Session) { check(s); server = s },
	}, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
		_, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}, {Name: "x-description", Value: "another field block has been decoded"}}, true)
		if err != nil {
			t.Fatal(err)
		}
	}})
	offers := slices.Clone(request)
	offers[len(offers)-1].Value = "chat, Chat"
	offers = append(offers, zh2.Header{Name: "sec-websocket-protocol", Value: "v2.test"})
	ordinary := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/snapshot"}}
	for _, selected := range []string{"v2.test", "Chat", "", "chat"} {
		choice = selected
		oldClient, oldServer := client, server
		stream, err := p.a.Open(p.client, offers)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.pump(); err != nil {
			t.Fatal(err)
		}
		if oldClient.Subprotocol() != nil || oldServer.Subprotocol() != nil {
			t.Fatal("a stale handle observed the next selection")
		}
		check(client)
		check(server)
		clientView, serverView := client.Subprotocol(), server.Subprotocol()
		if _, _, err := p.client.Request(ordinary, true); err != nil {
			t.Fatal(err)
		}
		if err := p.pump(); err != nil {
			t.Fatal(err)
		}
		if string(clientView) != choice || string(serverView) != choice {
			t.Fatalf("sibling headers changed selection to %q or %q", clientView, serverView)
		}
		if err := stream.Reset(zh2.ErrCodeCancel); err != nil {
			t.Fatal(err)
		}
		if err := p.pump(); err != nil {
			t.Fatal(err)
		}
		if client.Subprotocol() != nil || server.Subprotocol() != nil {
			t.Fatal("retired session exposed its selection")
		}
	}
}

func TestBindingOpeningSchemes(t *testing.T) {
	for _, scheme := range []string{"http", "https", "HTTP", "hTtPs", "ws", "wss", "ftp", "httpx"} {
		valid := scheme == "http" || scheme == "https" || scheme == "HTTP" || scheme == "hTtPs"
		for _, role := range []string{"client", "server"} {
			t.Run(role+"/"+scheme, func(t *testing.T) {
				accepted, opened, failed := 0, 0, 0
				p := newPair(t, wsurex.Options{Sessions: 1}, wsurex.Options{
					Sessions: 1,
					Accept: func(r zh2.StreamRef, hs []zh2.Header) (string, error) {
						accepted++
						return accept(r, hs)
					},
					OnOpen: func(wsurex.Session) { opened++ },
					OnOpenError: func(_ zh2.StreamRef, err error) {
						failed++
						if err != wsurex.ErrOpening {
							t.Error(err)
						}
					},
				}, zh2.Options{})
				headers := slices.Clone(request)
				headers[2].Value = scheme
				if role == "client" {
					r, err := p.a.Open(p.client, headers)
					if valid {
						if err != nil {
							t.Fatal(err)
						}
					} else if err != wsurex.ErrOpening || r.Valid() {
						t.Fatalf("invalid opening: stream=%+v err=%v", r, err)
					}
				} else if _, _, err := p.client.Request(headers, false); err != nil {
					t.Fatal(err)
				}
				if err := p.pump(); err != nil {
					t.Fatal(err)
				}
				if valid {
					if accepted != 1 || opened != 1 || failed != 0 {
						t.Fatalf("accepted=%d opened=%d failed=%d", accepted, opened, failed)
					}
				} else {
					wantFailures := 0
					if role == "server" {
						wantFailures = 1
					}
					if accepted != 0 || opened != 0 || failed != wantFailures {
						t.Fatalf("accepted=%d opened=%d failed=%d", accepted, opened, failed)
					}
					// Rejection must leave the only WS slot and the parent usable.
					p.open(t)
					if opened != 1 {
						t.Fatal("valid opening after rejection was not published")
					}
				}
			})
		}
	}
}

func TestBindingClientRejectsExtensionFields(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []string
	}{
		{"empty", []string{""}},
		{"offer", []string{"permessage-deflate"}},
		{"hidden-offer", []string{"", "permessage-deflate"}},
		{"repeated-empty", []string{"", ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opened := 0
			p := newPair(t, wsurex.Options{Sessions: 1}, wsurex.Options{Sessions: 1, Accept: accept,
				OnOpen: func(wsurex.Session) { opened++ }}, zh2.Options{})
			headers := slices.Clone(request)
			for _, value := range tc.values {
				headers = append(headers, zh2.Header{Name: "sec-websocket-extensions", Value: value})
			}
			if r, err := p.a.Open(p.client, headers); err != wsurex.ErrOpening || r.Valid() {
				t.Fatalf("extension fields %q: stream=%+v err=%v", tc.values, r, err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if opened != 0 {
				t.Fatal("rejected request reached the server")
			}
			p.open(t)
			if opened != 1 {
				t.Fatal("rejected request consumed session capacity")
			}
		})
	}
}

func TestSubprotocolListByRole(t *testing.T) {
	full := strings.Repeat("a", 1024)
	// 62 one-byte and 300 two-byte names fit in 1,023 bytes with separators.
	dense := strings.Split("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789", "")
	for i := range 300 {
		dense = append(dense, strconv.FormatInt(int64(36+i), 36))
	}
	names := make([]string, 600)
	for i := range names {
		names[i] = "v" + strconv.Itoa(len(names)-i)
	}
	short := strings.Join(names[:200], ",")
	long := strings.Join(names, ",")
	for _, tc := range []struct {
		name               string
		fields             []string
		selected           string
		canSend, canAccept bool
	}{
		{"absent", nil, "", true, true},
		{"distinct-fields", []string{"chat", "Chat"}, "Chat", true, true},
		{"full-selection", []string{full}, full, true, true},
		{"full-list", []string{full[:1022], "b"}, "b", true, true},
		{"short-names", []string{strings.Join(dense, ",")}, "10", true, true},
		{"comma-over-limit", []string{full[:1023], "b"}, "b", false, true},
		{"large-unselected-name", []string{full + "a", "b"}, "b", false, true},
		{"many-names", []string{short, "V500"}, "v500", true, true},
		{"many-names-duplicate", []string{short, "other, v500"}, "", false, false},
		{"large-server-offer", []string{long, "other"}, "v1", false, true},
		{"large-server-duplicate", []string{long, "v1"}, "", false, false},
		{"empty-between", []string{"chat,,other"}, "other", false, true},
		{"empty-at-edges", []string{"", ",chat, ,other,"}, "chat", false, true},
		{"only-empty", []string{",,", ""}, "", false, false},
		{"duplicate", []string{"chat,", ",chat"}, "chat", false, false},
		{"invalid-token", []string{"chat,,bad name"}, "chat", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers := slices.DeleteFunc(slices.Clone(request), func(h zh2.Header) bool {
				return h.Name == "sec-websocket-protocol"
			})
			for _, v := range tc.fields {
				headers = append(headers, zh2.Header{Name: "sec-websocket-protocol", Value: v})
			}
			var accepted, opened, failed int
			p := newPair(t, wsurex.Options{}, wsurex.Options{
				Accept: func(_ zh2.StreamRef, hs []zh2.Header) (string, error) {
					accepted++
					if !slices.Equal(hs, headers) {
						t.Error("opening changed the offered fields or their order")
					}
					return tc.selected, nil
				},
				OnOpen: func(s wsurex.Session) {
					opened++
					if got := string(s.Subprotocol()); got != tc.selected {
						t.Errorf("selected %q, want %q", got, tc.selected)
					}
				},
				OnOpenError: func(_ zh2.StreamRef, err error) {
					failed++
					if err != wsurex.ErrOpening {
						t.Error(err)
					}
				},
			}, zh2.Options{})
			r, err := p.a.Open(p.client, headers)
			if tc.canSend {
				if err != nil || !r.Valid() {
					t.Fatalf("local opening: stream %v, err %v", r, err)
				}
			} else {
				if r.Valid() || err != wsurex.ErrOpening {
					t.Fatalf("local refusal: stream %v, err %v", r, err)
				}
				if _, _, err := p.client.Request(headers, false); err != nil {
					t.Fatal(err)
				}
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if tc.canAccept {
				if accepted != 1 || opened != 1 || failed != 0 {
					t.Fatalf("accepted %d, opened %d, failed %d", accepted, opened, failed)
				}
			} else if accepted != 0 || opened != 0 || failed != 1 {
				t.Fatalf("accepted %d, opened %d, failed %d", accepted, opened, failed)
			}
		})
	}
}

func BenchmarkSubprotocols(b *testing.B) {
	for _, count := range []int{2, 32, 256} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			// Fixed-width tokens in preference order, up to 1,023 bytes.
			names := make([]string, count)
			for i := range names {
				names[i] = strconv.Itoa(100 + (i*37)%count)
			}
			headers := slices.Clone(request)
			headers[len(headers)-1].Value = strings.Join(names, ",")
			opened := 0
			p := newPair(b, wsurex.Options{Sessions: 1, OnOpen: func(wsurex.Session) { opened++ }},
				wsurex.Options{Sessions: 1, Accept: func(zh2.StreamRef, []zh2.Header) (string, error) {
					return names[0], nil
				}}, zh2.Options{})
			b.ReportAllocs()
			for b.Loop() {
				r, err := p.a.Open(p.client, headers)
				if err != nil {
					b.Fatal(err)
				}
				if err = p.pump(); err != nil {
					b.Fatal(err)
				}
				if err = r.Reset(zh2.ErrCodeCancel); err != nil {
					b.Fatal(err)
				}
				if err = p.pump(); err != nil {
					b.Fatal(err)
				}
			}
			if opened != b.N {
				b.Fatalf("opened %d sessions, want %d", opened, b.N)
			}
		})
	}
}

func TestBindingServerExtensionSyntax(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []string
		valid  bool
	}{
		{"absent", nil, true},
		{"offer", []string{"permessage-deflate"}, true},
		{"parameters", []string{"permessage-deflate; client_max_window_bits; server_max_window_bits=12"}, true},
		{"quoted", []string{"unknown; mode=\"token\""}, true},
		{"escaped", []string{"unknown; mode=\"to\\ken\""}, true},
		{"whitespace", []string{"unknown ;\tmode = \"token\" ; flag"}, true},
		{"list", []string{"first, second; flag"}, true},
		{"fields", []string{"first", "second; flag"}, true},
		{"empty-elements", []string{",first, ,second,,"}, true},
		{"empty-field", []string{"", "first"}, true},
		{"empty", []string{""}, false},
		{"commas-only", []string{",,,"}, false},
		{"no-extension", []string{";flag"}, false},
		{"no-parameter", []string{"unknown;"}, false},
		{"no-name", []string{"unknown;=token"}, false},
		{"no-value", []string{"unknown;flag="}, false},
		{"empty-quoted", []string{"unknown;flag=\"\""}, false},
		{"open-quote", []string{"unknown;flag=\"token"}, false},
		{"open-escape", []string{"unknown;flag=\"token\\"}, false},
		{"quoted-space", []string{"unknown;flag=\"two words\""}, false},
		{"quoted-comma", []string{"unknown;flag=\"a,b\""}, false},
		{"escaped-separator", []string{"unknown;flag=\"a\\,b\""}, false},
		{"extra-token", []string{"first second"}, false},
		{"extra-value", []string{"unknown;flag=token=value"}, false},
		{"unicode", []string{"unknown;flag=é"}, false},
		{"bad-second-field", []string{"first", "second;"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accepted, opened, failed, siblings := 0, 0, 0, 0
			p := newPair(t, wsurex.Options{Sessions: 1}, wsurex.Options{
				Sessions: 1,
				Accept: func(r zh2.StreamRef, hs []zh2.Header) (string, error) {
					accepted++
					return accept(r, hs)
				},
				OnOpen: func(wsurex.Session) { opened++ },
				OnOpenError: func(_ zh2.StreamRef, err error) {
					failed++
					if err != wsurex.ErrOpening {
						t.Error(err)
					}
				},
			}, zh2.Options{OnHeaders: func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				siblings++
				if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "204"}}, true); err != nil {
					t.Error(err)
				}
			}})
			headers := slices.Clone(request)
			for _, value := range tc.values {
				headers = append(headers, zh2.Header{Name: "sec-websocket-extensions", Value: value})
			}
			if _, _, err := p.client.Request(headers, false); err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if tc.valid {
				if accepted != 1 || opened != 1 || failed != 0 {
					t.Fatalf("accepted=%d opened=%d failed=%d", accepted, opened, failed)
				}
			} else {
				if accepted != 0 || opened != 0 || failed != 1 {
					t.Fatalf("accepted=%d opened=%d failed=%d", accepted, opened, failed)
				}
				p.open(t)
				if opened != 1 {
					t.Fatal("invalid offer consumed session capacity")
				}
			}
			ordinary := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"},
				{Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
			if _, _, err := p.client.Request(ordinary, true); err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			if siblings != 1 || p.client.Closed() || p.server.Closed() {
				t.Fatal("WS opening affected other HTTP streams")
			}
		})
	}
}

func TestBindingExtensionOpeningAllocations(t *testing.T) {
	opened := 0
	p := newPair(t, wsurex.Options{Sessions: 1}, wsurex.Options{Sessions: 1, Accept: accept,
		OnOpen: func(wsurex.Session) { opened++ }}, zh2.Options{})
	headers := append(slices.Clone(request),
		zh2.Header{Name: "sec-websocket-protocol", Value: ",irc,,"},
		zh2.Header{Name: "sec-websocket-extensions", Value: ""},
		zh2.Header{Name: "sec-websocket-extensions", Value: "permessage-deflate; client_max_window_bits, unknown; mode=\"to\\ken\""})
	run := func() {
		r, _, err := p.client.Request(headers, false)
		if err != nil {
			panic(err)
		}
		if err = p.pump(); err != nil {
			panic(err)
		}
		if err = r.Reset(zh2.ErrCodeCancel); err != nil {
			panic(err)
		}
		if err = p.pump(); err != nil {
			panic(err)
		}
	}
	if first, reused := testalloc.Count(run); first != 0 || reused != 0 {
		t.Fatalf("extension opening allocations on first use = %d, across %d reuses = %d", first, testalloc.Reuses, reused)
	}
	if want := 1 + testalloc.Reuses; opened != want {
		t.Fatalf("openings = %d, want %d", opened, want)
	}
}
