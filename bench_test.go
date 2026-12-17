// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"context"
	"testing"

	"code.hybscloud.com/zws"
)

func BenchmarkParseFrame(b *testing.B) {
	// Unmasked text frame with 100-byte payload
	frame := make([]byte, 2+100)
	frame[0] = 0x81 // FIN + text
	frame[1] = 100
	for i := 2; i < len(frame); i++ {
		frame[i] = 'A'
	}
	for b.Loop() {
		zws.ParseFrame(frame)
	}
}

func BenchmarkEncodeFrame(b *testing.B) {
	payload := make([]byte, 100)
	buf := make([]byte, zws.FrameSize(100, false))
	for b.Loop() {
		zws.EncodeFrame(buf, true, 0x01, false, [4]byte{}, payload)
	}
}

func BenchmarkMaskPayload(b *testing.B) {
	payload := make([]byte, 1024)
	key := [4]byte{0xAA, 0xBB, 0xCC, 0xDD}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		zws.MaskPayload(payload, key)
	}
}

func BenchmarkMaskedInput(b *testing.B) {
	for _, tc := range []struct {
		name        string
		size, chunk int
	}{
		{"short", 7, 7},
		{"full", 4096, 4096},
		{"split", 4096, 257},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := engine(b, zws.ServerRole, zws.Options{ChunkBytes: tc.chunk})
			wire := wsframe(true, zws.OpBinary, make([]byte, tc.size), true)
			b.SetBytes(int64(tc.size))
			b.ReportAllocs()
			for b.Loop() {
				if n, err := c.Input(wire, 32); n != len(wire) || err != nil {
					b.Fatalf("input: %d, %v", n, err)
				}
			}
		})
	}
}

func BenchmarkMsgReassemblySingleFrame(b *testing.B) {
	mr := zws.NewMsgReassembly(1 << 20)
	f := zws.Frame{Fin: true, Opcode: 0x1, Payload: []byte("hello")}
	for b.Loop() {
		mr.Feed(f)
		mr.Reset()
	}
}

func BenchmarkParseClosePayload(b *testing.B) {
	payload := []byte{0x03, 0xE8, 'b', 'y', 'e'}
	for b.Loop() {
		zws.ParseClosePayload(payload)
	}
}

func BenchmarkWsConnFeedData(b *testing.B) {
	h := &benchHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 8192)

	// Pre-encode a small text frame
	frame := make([]byte, 2+4+10)
	key := [4]byte{0x11, 0x22, 0x33, 0x44}
	frame[0] = 0x81 // FIN + text
	frame[1] = 0x80 | 10
	copy(frame[2:6], key[:])
	for i := 0; i < 10; i++ {
		frame[6+i] = 'X' ^ key[i&3]
	}

	for b.Loop() {
		wc.FeedData(frame)
	}
}

type benchHandler struct{}

func (h *benchHandler) HandleMessage(_ context.Context, _ *zws.WsConn, _ zws.Message)    {}
func (h *benchHandler) HandleClose(_ context.Context, _ *zws.WsConn, _ uint16, _ []byte) {}
func (h *benchHandler) HandleError(_ context.Context, _ *zws.WsConn, _ error)            {}
