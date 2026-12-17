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
