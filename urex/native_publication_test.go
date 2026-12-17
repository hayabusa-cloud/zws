// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"net"
	"testing"
	"time"

	"code.hybscloud.com/zh2"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

// The peer constructs literal HPACK blocks and WS frames directly. It uses the
// standalone header decoder to check the implementation's compressed responses.
func literalBlock(hs []zh2.Header) []byte {
	var block []byte
	for _, h := range hs {
		block = append(block, 0, byte(len(h.Name)))
		block = append(block, h.Name...)
		block = append(block, byte(len(h.Value)))
		block = append(block, h.Value...)
	}
	return block
}

func connectFields() map[string]string {
	return map[string]string{":method": "CONNECT", ":scheme": "http", ":authority": "localhost", ":path": "/chat", ":protocol": "websocket", "sec-websocket-version": "13", "sec-websocket-protocol": "chat, other"}
}

func checkBlock(block []byte, want map[string]string) error {
	got := make(map[string]string)
	count := 0
	dec := zh2.NewHpackDecoder(4096, func(h zh2.Header) { got[h.Name] = h.Value; count++ })
	if err := dec.Decode(block); err != nil {
		return err
	}
	if count != len(want) || !maps.Equal(want, got) {
		return fmt.Errorf("opening fields %v, want %v", got, want)
	}
	return nil
}

func readOn(c net.Conn, kind byte, stream uint32) (byte, []byte, error) {
	for {
		typ, flags, id, data, err := readH2(c)
		if err != nil {
			return 0, nil, err
		}
		if typ == kind && id == stream {
			return flags, data, nil
		}
		if typ == 7 || typ == 3 && id == stream {
			return 0, nil, fmt.Errorf("stream %d received H2 %d %x", stream, typ, data)
		}
	}
}

func openPeerTunnel(c net.Conn) error {
	if _, err := io.WriteString(c, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"); err != nil {
		return err
	}
	if err := writeH2(c, 4, 0, 0, nil); err != nil {
		return err
	}
	for {
		flags, data, err := readOn(c, 4, 0)
		if err != nil {
			return err
		}
		if flags&1 != 0 {
			continue
		}
		enabled := false
		for len(data) >= 6 {
			if binary.BigEndian.Uint16(data) == 8 && binary.BigEndian.Uint32(data[2:]) == 1 {
				enabled = true
			}
			data = data[6:]
		}
		if !enabled || len(data) != 0 {
			return fmt.Errorf("expected ENABLE_CONNECT_PROTOCOL")
		}
		if err = writeH2(c, 4, 1, 0, nil); err != nil {
			return err
		}
		break
	}
	if err := writeH2(c, 1, 4, 1, literalBlock(request)); err != nil {
		return err
	}
	flags, block, err := readOn(c, 1, 1)
	if err != nil {
		return err
	}
	if flags != 4 {
		return fmt.Errorf("opening flags %x", flags)
	}
	return checkBlock(block, map[string]string{":status": "200", "sec-websocket-protocol": "chat"})
}

func peerFrame(op byte, data []byte) []byte {
	wire := []byte{op, 0x80 | byte(len(data)), 1, 2, 3, 4}
	for i, v := range data {
		wire = append(wire, v^byte(1+(i&3)))
	}
	return wire
}

func expectData(c net.Conn, id uint32, want []byte, end bool) error {
	var data []byte
	for {
		flags, part, err := readOn(c, 0, id)
		if err != nil {
			return err
		}
		data = append(data, part...)
		if len(data) > len(want) || !bytes.Equal(data, want[:len(data)]) {
			return fmt.Errorf("stream %d DATA %x, want %x", id, data, want)
		}
		if flags&1 != 0 || len(data) == len(want) && !end {
			if (flags&1 != 0) != end || len(data) != len(want) {
				return fmt.Errorf("unexpected end on stream %d", id)
			}
			return nil
		}
	}
}

func snapshot(c net.Conn, id uint32, want string) error {
	block := literalBlock([]zh2.Header{{Name: ":method", Value: "GET"}, {Name: ":scheme", Value: "http"}, {Name: ":authority", Value: "localhost"}, {Name: ":path", Value: "/snapshot"}})
	if err := writeH2(c, 1, 5, id, block); err != nil {
		return err
	}
	return expectData(c, id, []byte(want), true)
}

func publicationPeer(c net.Conn, mode string) error {
	if err := openPeerTunnel(c); err != nil {
		return err
	}
	start := peerFrame(1, []byte("Gate \xe2\x82"))
	for _, part := range [][]byte{start[:3], start[3:], peerFrame(0x89, []byte("p"))} {
		if err := writeH2(c, 0, 0, 1, part); err != nil {
			return err
		}
	}
	if err := expectData(c, 1, []byte{0x8a, 1, 'p'}, false); err != nil {
		return err
	}
	if err := snapshot(c, 3, "old"); err != nil {
		return err
	}
	want := "old"
	if mode != "interrupted" {
		want = "Gate €"
		if err := writeH2(c, 0, 0, 1, peerFrame(0x80, []byte{0xac})); err != nil {
			return err
		}
		// This Pong witnesses ordered processing through FIN. The edit's
		// application receipt is a separate text message.
		if err := writeH2(c, 0, 0, 1, peerFrame(0x89, []byte("q"))); err != nil {
			return err
		}
		if err := expectData(c, 1, []byte{0x8a, 1, 'q'}, false); err != nil {
			return err
		}
	}
	if mode == "before-receipt" {
		if err := writeH2(c, 3, 0, 1, []byte{0, 0, 0, 8}); err != nil {
			return err
		}
	} else {
		if mode == "acknowledged" {
			if err := writeH2(c, 0, 0, 1, peerFrame(0x81, []byte("receipt?"))); err != nil {
				return err
			}
			if err := expectData(c, 1, append([]byte{0x81, 7}, "applied"...), false); err != nil {
				return err
			}
		}
		if err := writeH2(c, 0, 1, 1, peerFrame(0x88, []byte{3, 232})); err != nil {
			return err
		}
		if err := expectData(c, 1, []byte{0x88, 2, 3, 232}, true); err != nil {
			return err
		}
	}
	return snapshot(c, 5, want)
}

func TestNativeNegotiatedPublication(t *testing.T) {
	for _, mode := range []string{"interrupted", "before-receipt", "acknowledged"} {
		t.Run(mode, func(t *testing.T) {
			label := "old"
			edits := 0
			core := zws.Options{AssemblyBytes: 64, ChunkBytes: 2, OnComplete: func(tk zws.Ticket) { _ = tk.Return() },
				OnMessage: func(c *zws.Conn, m zws.Message) {
					switch string(m.Payload) {
					case "Gate €":
						label = string(m.Payload)
						edits++
					case "receipt?":
						if label != "Gate €" {
							t.Error("receipt preceded edit")
						}
						if _, err := c.Send(zws.OpText, []byte("applied")); err != nil {
							t.Error(err)
						}
					default:
						t.Errorf("unexpected message %q", m.Payload)
					}
				}}
			srv, _ := nativeHTTP(t, wsurex.Options{Accept: accept, Core: core, Quantum: 1}, nil, func(s zh2.StreamRef, _ []zh2.Header, _ bool) {
				if _, err := s.SendHeaders([]zh2.Header{{Name: ":status", Value: "200"}}, false); err != nil {
					t.Error(err)
				}
				if _, err := s.SendData([]byte(label), true); err != nil {
					t.Error(err)
				}
			})
			c, err := net.DialTimeout("tcp4", listen(t, srv), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(4 * time.Second))
			result := make(chan error, 1)
			go func() { result <- publicationPeer(c, mode) }()
			pollNative(t, func() bool {
				select {
				case err = <-result:
					return true
				default:
					return false
				}
			}, srv)
			if err != nil {
				t.Fatal(err)
			}
			if (mode == "interrupted" && edits != 0) || (mode != "interrupted" && edits != 1) {
				t.Fatal("edits", edits)
			}
		})
	}
}
