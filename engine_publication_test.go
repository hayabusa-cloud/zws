// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"unicode/utf8"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zws"
)

func TestTerminalWriteClosesAdmissionBeforeCallback(t *testing.T) {
	for _, role := range []zws.Role{zws.ServerRole, zws.ClientRole} {
		for _, prior := range []error{nil, errors.New("owner stopped")} {
			writeErr := errors.New("write stopped")
			var c *zws.Conn
			calls := 0
			c = engine(t, role, zws.Options{Commands: 1, OnComplete: func(ticket zws.Ticket) {
				calls++
				result, ok := ticket.Observe()
				if !ok || result.Err != writeErr || !result.Done || !result.Released || result.Written != 1 {
					t.Errorf("terminal ticket %+v, live %v", result, ok)
				}
				if err := ticket.Return(); err != nil {
					t.Fatal(err)
				}
				want := writeErr
				if prior != nil {
					want = prior
				}
				if c.Err() != want || c.Phase() != zws.WsPhaseClosed {
					t.Errorf("callback observed phase %v, cause %v, want %v", c.Phase(), c.Err(), want)
				}
				if calls == 1 {
					if _, err := c.Send(zws.OpBinary, nil); err != zws.ErrClosed {
						t.Errorf("callback re-admission returned %v", err)
					}
				}
			}})
			if _, err := c.Send(zws.OpText, []byte("ab")); err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			if err := out.Accept(); err != nil {
				t.Fatal(err)
			}
			if prior != nil {
				c.Revoke(prior)
			}
			if err := out.Advance(len(out.Bytes())-1, writeErr); err != nil {
				t.Fatal(err)
			}
			if calls != 1 || !c.Retired() {
				t.Fatalf("callbacks %d, retired %v", calls, c.Retired())
			}
		}
	}
}

type publicationFrame struct {
	opcode uint8
	final  bool
	body   []byte
}

type publication struct {
	opcode uint8
	body   string
}

// The oracle works on complete logical frames and uses the standard UTF-8
// validator. Wire encoding, incremental scalar state, and callback partitioning
// belong to the implementation under test.
func expectedPublications(frames []publicationFrame) (out []publication, err error) {
	var data []byte
	var kind uint8
	for _, f := range frames {
		switch f.opcode {
		case zws.OpText, zws.OpBinary:
			kind, data = f.opcode, nil
		case zws.OpPing, zws.OpPong:
			continue
		case zws.OpClose:
			return out, nil
		}
		data = append(data, f.body...)
		if f.final {
			if kind == zws.OpText && !utf8.Valid(data) {
				return out, zws.ErrProtocolViolation
			}
			out = append(out, publication{kind, string(data)})
		}
	}
	return out, nil
}

func TestAtomicPublicationAcrossPartitions(t *testing.T) {
	for _, role := range []zws.Role{zws.ClientRole, zws.ServerRole} {
		for _, frames := range [][]publicationFrame{
			{{zws.OpText, false, nil}, {zws.OpContinuation, true, nil}},
			{{zws.OpText, true, []byte("old")}, {zws.OpText, false, []byte("Gate \xe2\x82")}, {zws.OpPing, true, []byte("p")}, {zws.OpContinuation, true, []byte{0xac}}},
			{{zws.OpText, true, []byte("old")}, {zws.OpText, false, []byte("Gate \xe2\x82")}, {zws.OpPing, true, []byte("p")}, {zws.OpClose, true, nil}},
			{{zws.OpBinary, true, []byte{0xff}}, {zws.OpText, false, []byte{0xf4}}, {zws.OpContinuation, true, []byte{0x8f, 0xbf, 0xbf}}},
			{{zws.OpBinary, true, []byte{0xff}}, {zws.OpText, false, []byte{0xf4}}, {zws.OpContinuation, true, []byte{0x90, 0x80, 0x80}}},
			{{zws.OpText, false, []byte{0xe0}}, {zws.OpContinuation, true, nil}},
		} {
			var wire []byte
			for _, f := range frames {
				wire = append(wire, wsframe(f.final, f.opcode, f.body, role == zws.ServerRole)...)
			}
			want, wantErr := expectedPublications(frames)
			check := func(cuts []int) {
				t.Helper()
				var got []publication
				c := engine(t, role, zws.Options{Commands: 1, SendBytes: 8, AssemblyBytes: 24, ChunkBytes: 3, OnMessage: func(_ *zws.Conn, m zws.Message) {
					got = append(got, publication{m.Opcode, string(m.Payload)})
				}})
				var err error
				pos := 0
				for _, end := range cuts {
					for pos < end {
						var n int
						n, err = c.Input(wire[pos:end], 1)
						pos += n
						if err != nil && !iox.IsSemantic(err) {
							break
						}
						if n == 0 {
							t.Fatal("stalled parser")
						}
					}
					if err != nil && !iox.IsSemantic(err) {
						break
					}
				}
				if iox.IsSemantic(err) {
					err = nil
				}
				if err != wantErr || !slices.Equal(got, want) {
					t.Fatalf("role %v cuts %v got %v, %v; want %v, %v", role, cuts, got, err, want, wantErr)
				}
			}
			original := bytes.Clone(wire)
			if len(wire) <= 12 {
				for mask := 0; mask < 1<<(len(wire)-1); mask++ {
					var cuts []int
					for i := 1; i < len(wire); i++ {
						if mask&(1<<(i-1)) != 0 {
							cuts = append(cuts, i)
						}
					}
					check(append(cuts, len(wire)))
				}
			} else {
				for a := 1; a <= len(wire); a++ {
					for b := a; b <= len(wire); b++ {
						check([]int{a, b, len(wire)})
					}
				}
				var unit []int
				for end := 1; end <= len(wire); end++ {
					unit = append(unit, end)
				}
				check(unit)
			}
			if !bytes.Equal(wire, original) {
				t.Fatal("Input changed caller bytes")
			}
		}
	}
}
