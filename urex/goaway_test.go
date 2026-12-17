// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

func TestStoppedBindingKeepsHTTPAvailable(t *testing.T) {
	var refused, resets, responses int
	client := wsurex.Options{OnOpenError: func(zh2.StreamRef, error) { resets++ }}
	server := wsurex.Options{
		Accept: func(zh2.StreamRef, []zh2.Header) (string, error) {
			t.Error("late CONNECT reached Accept")
			return "chat", nil
		},
		OnOpenError: func(_ zh2.StreamRef, err error) {
			refused++
			if err != zws.ErrClosed {
				t.Errorf("late CONNECT returned %v", err)
			}
		},
	}
	p := newPairWithParents(t, client, server, zh2.Options{
		OnHeaders: func(_ zh2.StreamRef, headers []zh2.Header, end bool) {
			if end && len(headers) > 0 && headers[0] == (zh2.Header{Name: ":status", Value: "200"}) {
				responses++
			}
		},
	}, zh2.Options{
		Commands: 1,
		OnReset:  func(zh2.StreamRef, uint32) { t.Error("WebSocket reset reached HTTP handler") },
		OnHeaders: func(r zh2.StreamRef, _ []zh2.Header, _ bool) {
			if _, err := r.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, true); err != nil {
				t.Errorf("ordinary HTTP response failed: %v", err)
			}
		},
	})
	if _, err := p.a.Open(p.client, request); err != nil {
		t.Fatal(err)
	}
	if !p.b.Step(p.now, true).Retired {
		t.Fatal("idle server did not retire")
	}
	// Only the HTTP/2 parent runs from here. Nobody can return a new
	// WebSocket response ticket to its single command slot.
	flushParent(t, p.client, p.server)
	flushParent(t, p.server, p.client)
	get := []zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/"}}
	if _, _, err := p.client.Request(get, true); err != nil {
		t.Fatal(err)
	}
	flushParent(t, p.client, p.server)
	flushParent(t, p.server, p.client)
	if refused != 1 || resets != 1 || responses != 1 {
		t.Fatalf("refusals %d, peer resets %d, HTTP responses %d", refused, resets, responses)
	}
}

func TestBindingStopWithHeldTicket(t *testing.T) {
	var p *pair
	var sibling wsurex.Session
	var closes int
	checkOpen := func() {
		t.Helper()
		if r, err := p.a.Open(p.client, request); r != (zh2.StreamRef{}) || err != zws.ErrClosed {
			t.Errorf("opening during shutdown returned stream %d, %v", r.ID(), err)
		}
	}
	p = newPair(t, wsurex.Options{
		Sessions: 3, // Leave a free slot for a retry from the first close callback.
		OnOpen:   func(s wsurex.Session) { sibling = s },
		Core: zws.Options{OnClose: func(*zws.Conn, error) {
			closes++
			if closes == 1 {
				checkOpen()
				if _, err := sibling.Send(zws.OpText, []byte("late")); err != zws.ErrStale {
					t.Errorf("sibling send returned %v", err)
				}
			}
		}},
	}, wsurex.Options{Accept: accept}, zh2.Options{})
	p.open(t)
	p.open(t)
	held, err := sibling.Send(zws.OpText, []byte("queued"))
	if err != nil {
		t.Fatal(err)
	}
	if state := p.a.Step(p.now, true); state.Retired || closes != 2 {
		t.Fatalf("shutdown with held ticket: %+v, closes %d", state, closes)
	}
	if r, ok := held.Observe(); !ok || !r.Done || r.Err != zws.ErrClosed {
		t.Fatalf("queued command result %+v, valid %t", r, ok)
	}
	if err := held.Return(); err != nil {
		t.Fatal(err)
	}
	// A later turn cannot undo the stop, even without another stop signal.
	if !p.a.Step(p.now, false).Retired {
		t.Fatal("ticket return did not allow retirement")
	}
	checkOpen()
}

func TestClientOpeningAfterDrain(t *testing.T) {
	for _, slots := range []int{1, 2} {
		for _, peer := range []bool{false, true} {
			t.Run(fmt.Sprintf("slots=%d/peer=%t", slots, peer), func(t *testing.T) {
				var existing wsurex.Session
				var opens, failures int
				var received string
				p := newPair(t, wsurex.Options{Sessions: slots,
					OnOpen:      func(s wsurex.Session) { existing = s; opens++ },
					OnOpenError: func(zh2.StreamRef, error) { failures++ },
				}, wsurex.Options{Accept: accept, Core: zws.Options{
					OnChunk: func(_ *zws.Conn, chunk zws.Chunk) { received += string(chunk.Data) },
				}}, zh2.Options{})
				p.open(t)
				checkRefusal := func(want error) {
					t.Helper()
					if r, err := p.a.Open(p.client, request); r != (zh2.StreamRef{}) || err != want {
						t.Errorf("new opening = stream %d, %v; want no stream, %v", r.ID(), err, want)
					}
				}
				if slots == 1 {
					checkRefusal(iox.ErrWouldBlock)
				}
				parent := p.client
				if peer {
					parent = p.server
				}
				if err := parent.Drain(time.Time{}); err != nil {
					t.Fatal(err)
				}
				if err := p.pump(); err != nil {
					t.Fatal(err)
				}
				checkRefusal(zh2.ErrDraining)
				ticket, err := existing.Send(zws.OpText, []byte("still open"))
				if err != nil {
					t.Fatal(err)
				}
				if err := p.pump(); err != nil || received != "still open" {
					t.Fatalf("existing tunnel delivered %q, err=%v", received, err)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				p.client.Abort(zh2.ErrClosed)
				checkRefusal(zh2.ErrClosed)
				if opens != 1 || failures != 0 {
					t.Fatalf("opening callbacks: opens=%d failures=%d", opens, failures)
				}
			})
		}
	}
}

func TestOpeningDuringPeerShutdown(t *testing.T) {
	for _, stage := range []string{"queued", "prepared", "delivered", "peer-reset"} {
		t.Run(stage, func(t *testing.T) {
			var client, newestServer wsurex.Session
			var failed zh2.StreamRef
			var clientOpens, serverOpens, failures int
			var received string
			p := newPair(t, wsurex.Options{
				OnOpen: func(s wsurex.Session) {
					clientOpens++
					if clientOpens == 1 {
						client = s
					}
				},
				OnOpenError: func(r zh2.StreamRef, err error) {
					if err != zws.ErrAbnormal {
						t.Errorf("opening error = %v", err)
					}
					failures++
					failed = r
				},
			}, wsurex.Options{Accept: accept, OnOpen: func(s wsurex.Session) {
				serverOpens++
				newestServer = s
			}, Core: zws.Options{OnChunk: func(_ *zws.Conn, c zws.Chunk) {
				received += string(c.Data)
			}}}, zh2.Options{})
			p.open(t)
			r, err := p.a.Open(p.client, request)
			if err != nil {
				t.Fatal(err)
			}
			var out zh2.Output
			var borrowed []byte
			switch stage {
			case "prepared":
				out, err = p.client.NextOutput()
				if err != nil {
					t.Fatal(err)
				}
				borrowed = bytes.Clone(out.Bytes())
			case "delivered", "peer-reset":
				if sent, err := transport(p.client, p.server); !sent || err != nil || serverOpens != 2 {
					t.Fatalf("server opening = %d, sent = %t, err = %v", serverOpens, sent, err)
				}
				if stage == "peer-reset" {
					if err := newestServer.Stream().Reset(zh2.ErrCodeCancel); err != nil {
						t.Fatal(err)
					}
				}
			}
			var frame [17]byte
			n := zh2.EncodeFrame(frame[:], zh2.FrameGoAway, 0, 0, zh2.EncodeGoAway(0x7fffffff, zh2.ErrCodeNoError))
			if used, err := p.client.Input(frame[:n], 1); used != n || iox.IsFailure(err) {
				t.Fatalf("GOAWAY consumed %d bytes, err = %v", used, err)
			}
			if r, err := p.a.Open(p.client, request); r.Valid() || err != zh2.ErrDraining {
				t.Fatalf("opening after GOAWAY: %v, %v", r, err)
			}
			if stage == "prepared" {
				if ready, err := out.Ready(); ready || err != zh2.ErrStreamReset || !bytes.Equal(borrowed, out.Bytes()) {
					t.Fatalf("withdrawn CONNECT: ready = %t, err = %v", ready, err)
				}
				if err := out.Discard(); err != nil {
					t.Fatal(err)
				}
			}
			if err := p.pump(); err != nil {
				t.Fatal(err)
			}
			wantServer := 1
			if stage == "delivered" || stage == "peer-reset" {
				wantServer = 2
			}
			if serverOpens != wantServer {
				t.Fatalf("server opened %d tunnels, want %d", serverOpens, wantServer)
			}
			if stage == "delivered" {
				if clientOpens != 2 || failures != 0 {
					t.Fatalf("delivered CONNECT: opens = %d, failures = %d", clientOpens, failures)
				}
			} else if clientOpens != 1 || failures != 1 || failed != r {
				t.Fatalf("refused CONNECT: opens = %d, failures = %d, matching stream = %t", clientOpens, failures, failed == r)
			}
			ticket, err := client.Core().Send(zws.OpText, []byte("still open"))
			if err != nil {
				t.Fatal(err)
			}
			if err := p.pump(); err != nil || received != "still open" {
				t.Fatalf("sibling received %q, err = %v", received, err)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
