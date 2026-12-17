// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zws"
)

func checkBorrowCapacity(t *testing.T, p []byte) {
	t.Helper()
	if cap(p) != len(p) {
		t.Errorf("borrowed %d bytes with capacity %d", len(p), cap(p))
	}
}

func TestParseFrameUnmaskedText(t *testing.T) {
	buf := []byte{0x81, 0x05, 'H', 'e', 'l', 'l', 'o'}
	frame, consumed, err := zws.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if consumed != 7 {
		t.Fatalf("consumed=%d, want 7", consumed)
	}
	if !frame.Fin {
		t.Fatal("expected FIN set")
	}
	if frame.Opcode != zws.OpText {
		t.Fatalf("opcode=%d, want %d", frame.Opcode, zws.OpText)
	}
	if frame.Masked {
		t.Fatal("expected unmasked")
	}
	if string(frame.Payload) != "Hello" {
		t.Fatalf("payload=%q", frame.Payload)
	}
}

func TestParseFrameMasked(t *testing.T) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	plaintext := []byte("Hello")
	masked := make([]byte, len(plaintext))
	for i, b := range plaintext {
		masked[i] = b ^ key[i&3]
	}

	buf := make([]byte, 2+4+5, 2+4+5+8)
	buf[0] = 0x81
	buf[1] = 0x85
	copy(buf[2:6], key[:])
	copy(buf[6:], masked)

	frame, consumed, err := zws.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if consumed != 11 {
		t.Fatalf("consumed=%d, want 11", consumed)
	}
	if !frame.Masked {
		t.Fatal("expected masked")
	}
	if string(frame.Payload) != "Hello" {
		t.Fatalf("payload=%q", frame.Payload)
	}
	checkBorrowCapacity(t, frame.Payload)
	if &frame.Payload[0] != &buf[6] {
		t.Fatal("masked payload does not borrow the decoded input")
	}
}

func TestParseFrameIncomplete(t *testing.T) {
	_, _, err := zws.ParseFrame([]byte{0x81})
	if err != iox.ErrWouldBlock {
		t.Fatalf("err=%v, want ErrWouldBlock", err)
	}
}

func TestParseFrameReservedBits(t *testing.T) {
	buf := []byte{0x91, 0x00}
	_, _, err := zws.ParseFrame(buf)
	if err != zws.ErrReservedBits {
		t.Fatalf("err=%v, want ErrReservedBits", err)
	}
}

func TestParseFrameReservedDataOpcode(t *testing.T) {
	buf := []byte{0x83, 0x00}
	_, _, err := zws.ParseFrame(buf)
	if err != zws.ErrProtocolViolation {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestParseFrameReservedControlOpcode(t *testing.T) {
	buf := []byte{0x8B, 0x00}
	_, _, err := zws.ParseFrame(buf)
	if err != zws.ErrProtocolViolation {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestParseFrame126BytePayload(t *testing.T) {
	payload := make([]byte, 200)
	for i := range payload {
		payload[i] = byte(i)
	}

	buf := make([]byte, 2+2+200)
	buf[0] = 0x82
	buf[1] = 126
	binary.BigEndian.PutUint16(buf[2:], 200)
	copy(buf[4:], payload)

	frame, consumed, err := zws.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if consumed != 204 {
		t.Fatalf("consumed=%d, want 204", consumed)
	}
	if len(frame.Payload) != 200 {
		t.Fatalf("payload length=%d, want 200", len(frame.Payload))
	}
}

func TestParseFrame64KPayload(t *testing.T) {
	plen := 70000
	buf := make([]byte, 2+8+plen)
	buf[0] = 0x82
	buf[1] = 127
	binary.BigEndian.PutUint64(buf[2:], uint64(plen))

	frame, consumed, err := zws.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if consumed != 10+plen {
		t.Fatalf("consumed=%d, want %d", consumed, 10+plen)
	}
	if len(frame.Payload) != plen {
		t.Fatalf("payload length=%d", len(frame.Payload))
	}
}

func TestParseFrameNonMinimal126PayloadLength(t *testing.T) {
	buf := make([]byte, 2+2+125)
	buf[0] = 0x82
	buf[1] = 126
	binary.BigEndian.PutUint16(buf[2:], 125)

	_, _, err := zws.ParseFrame(buf)
	if err != zws.ErrProtocolViolation {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestParseFrameNonMinimal127PayloadLength(t *testing.T) {
	buf := make([]byte, 2+8+126)
	buf[0] = 0x82
	buf[1] = 127
	binary.BigEndian.PutUint64(buf[2:], 126)

	_, _, err := zws.ParseFrame(buf)
	if err != zws.ErrProtocolViolation {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestEncodeFrameAndParse(t *testing.T) {
	payload := []byte("round trip")
	sz := zws.FrameSize(len(payload), false)
	dst := make([]byte, sz)
	n := zws.EncodeFrame(dst, true, zws.OpText, false, [4]byte{}, payload)
	if n != sz {
		t.Fatalf("encoded=%d, want %d", n, sz)
	}

	frame, consumed, err := zws.ParseFrame(dst[:n])
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if consumed != n {
		t.Fatalf("consumed=%d, want %d", consumed, n)
	}
	if string(frame.Payload) != "round trip" {
		t.Fatalf("payload=%q", frame.Payload)
	}
}

func TestEncodeFrameMaskedRoundTrip(t *testing.T) {
	payload := []byte("secret")
	key := [4]byte{0xAB, 0xCD, 0xEF, 0x12}
	sz := zws.FrameSize(len(payload), true)
	dst := make([]byte, sz)
	zws.EncodeFrame(dst, true, zws.OpBinary, true, key, payload)

	frame, _, err := zws.ParseFrame(dst)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(frame.Payload) != "secret" {
		t.Fatalf("payload=%q", frame.Payload)
	}
}

func TestEncodeFrameOverlappingPayload(t *testing.T) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	for _, size := range []int{5, 125, 126, 65535, 65536} {
		payload := make([]byte, size)
		for i := range payload {
			payload[i] = byte(i + 1)
		}
		for _, masked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/masked=%t", size, masked), func(t *testing.T) {
				buf := make([]byte, zws.FrameSize(size, masked))
				copy(buf, payload)
				n := zws.EncodeFrame(buf, true, zws.OpBinary, masked, key, buf[:size])
				if n != len(buf) {
					t.Fatalf("encoded %d bytes, want %d", n, len(buf))
				}
				frame, consumed, err := zws.ParseFrame(buf[:n])
				if err != nil || consumed != n || !frame.Fin || frame.Opcode != zws.OpBinary || frame.Masked != masked || (masked && frame.MaskKey != key) {
					t.Fatalf("decoded FIN=%t opcode=%x masked=%t key=%x, consumed %d, err %v", frame.Fin, frame.Opcode, frame.Masked, frame.MaskKey, consumed, err)
				}
				if !bytes.Equal(frame.Payload, payload) {
					t.Fatalf("decoded payload differs from source, starts with %x", frame.Payload[:min(16, len(frame.Payload))])
				}
			})
		}
	}
}

func TestEncodeFrameShortDestination(t *testing.T) {
	for _, masked := range []bool{false, true} {
		payload := bytes.Repeat([]byte{0x5a}, 126)
		size := zws.FrameSize(len(payload), masked)
		for _, room := range []int{size - 1, 1, 0} {
			t.Run(fmt.Sprintf("room=%d/masked=%t", room, masked), func(t *testing.T) {
				buf := bytes.Repeat([]byte{0xcc}, size)
				before := bytes.Clone(buf)
				if n := zws.EncodeFrame(buf[:room], true, zws.OpBinary, masked, [4]byte{}, payload); n != 0 || !bytes.Equal(buf, before) {
					t.Fatalf("returned %d bytes, destination modified=%t", n, !bytes.Equal(buf, before))
				}
			})
		}
	}
}

func TestFrameSizeSmall(t *testing.T) {
	n := zws.FrameSize(10, false)
	if n != 12 {
		t.Fatalf("FrameSize(10, false)=%d, want 12", n)
	}
}

func TestFrameSizeMedium(t *testing.T) {
	n := zws.FrameSize(200, false)
	if n != 204 {
		t.Fatalf("FrameSize(200, false)=%d, want 204", n)
	}
}

func TestFrameSizeLarge(t *testing.T) {
	n := zws.FrameSize(70000, false)
	if n != 70010 {
		t.Fatalf("FrameSize(70000, false)=%d, want 70010", n)
	}
}

func TestFrameSizeMasked(t *testing.T) {
	n := zws.FrameSize(10, true)
	if n != 16 {
		t.Fatalf("FrameSize(10, true)=%d, want 16", n)
	}
}

func TestFrameSizeLimits(t *testing.T) {
	for _, masked := range []bool{false, true} {
		header := 10
		if masked {
			header += 4
		}
		limit := math.MaxInt - header
		for _, tc := range []struct{ payload, want int }{
			{-1, -1}, {limit, math.MaxInt}, {limit + 1, -1}, {math.MaxInt, -1},
		} {
			if got := zws.FrameSize(tc.payload, masked); got != tc.want {
				t.Errorf("FrameSize(%d, %t) = %d, want %d", tc.payload, masked, got, tc.want)
			}
		}
	}
}

func TestFrameIsControl(t *testing.T) {
	f := zws.Frame{Opcode: zws.OpPing}
	if !f.IsControl() {
		t.Fatal("ping should be control")
	}
	f.Opcode = zws.OpText
	if f.IsControl() {
		t.Fatal("text should not be control")
	}
}

func TestParseMultipleFramesInBuffer(t *testing.T) {
	buf := []byte{
		0x81, 0x02, 'H', 'i',
		0x81, 0x03, 'B', 'y', 'e',
	}

	frame1, n1, err := zws.ParseFrame(buf)
	if err != nil {
		t.Fatalf("frame1: %v", err)
	}
	if string(frame1.Payload) != "Hi" {
		t.Fatalf("frame1 payload=%q", frame1.Payload)
	}
	checkBorrowCapacity(t, frame1.Payload)
	if extended := append(frame1.Payload, '!'); string(extended) != "Hi!" {
		t.Fatalf("extended payload=%q", extended)
	}

	frame2, _, err := zws.ParseFrame(buf[n1:])
	if err != nil {
		t.Fatalf("frame2: %v", err)
	}
	if string(frame2.Payload) != "Bye" {
		t.Fatalf("frame2 payload=%q", frame2.Payload)
	}
}

func TestParseCloseFrame(t *testing.T) {
	payload := make([]byte, 2)
	binary.BigEndian.PutUint16(payload, zws.CloseNormal)
	buf := make([]byte, 4)
	buf[0] = 0x88
	buf[1] = 0x02
	copy(buf[2:], payload)

	frame, _, err := zws.ParseFrame(buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if frame.Opcode != zws.OpClose {
		t.Fatalf("opcode=%d", frame.Opcode)
	}
	code := binary.BigEndian.Uint16(frame.Payload)
	if code != zws.CloseNormal {
		t.Fatalf("close code=%d", code)
	}
}

func TestParsePingFrame(t *testing.T) {
	buf := []byte{0x89, 0x04, 'p', 'i', 'n', 'g'}
	frame, consumed, err := zws.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if consumed != 6 {
		t.Fatalf("consumed=%d", consumed)
	}
	if frame.Opcode != zws.OpPing {
		t.Fatalf("opcode=%d", frame.Opcode)
	}
	if string(frame.Payload) != "ping" {
		t.Fatalf("payload=%q", frame.Payload)
	}
}

func TestParsePongFrame(t *testing.T) {
	buf := []byte{0x8A, 0x04, 'p', 'o', 'n', 'g'}
	frame, _, err := zws.ParseFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	if frame.Opcode != zws.OpPong {
		t.Fatalf("opcode=%d", frame.Opcode)
	}
}

func TestParseControlFrameTooLarge(t *testing.T) {
	// Control frame with payload > 125 bytes
	buf := make([]byte, 2+2+200)
	buf[0] = 0x89 // FIN=1, opcode=ping
	buf[1] = 126
	binary.BigEndian.PutUint16(buf[2:], 200)

	_, _, err := zws.ParseFrame(buf)
	if err != zws.ErrPayloadLimit {
		t.Fatalf("err=%v, want ErrPayloadLimit", err)
	}
}

func TestParseControlFrameNoFin(t *testing.T) {
	// Control frame without FIN
	buf := []byte{0x09, 0x04, 'p', 'i', 'n', 'g'} // FIN=0, opcode=ping
	_, _, err := zws.ParseFrame(buf)
	if err != zws.ErrPayloadLimit {
		t.Fatalf("err=%v, want ErrPayloadLimit", err)
	}
}

func TestParseIncomplete126(t *testing.T) {
	// 126-byte length header but no length bytes
	buf := []byte{0x82, 126}
	_, _, err := zws.ParseFrame(buf)
	if err != iox.ErrWouldBlock {
		t.Fatalf("err=%v", err)
	}
}

func TestParseIncomplete127(t *testing.T) {
	// 127-byte length header but no length bytes
	buf := []byte{0x82, 127}
	_, _, err := zws.ParseFrame(buf)
	if err != iox.ErrWouldBlock {
		t.Fatalf("err=%v", err)
	}
}

func TestParseIncompleteMaskKey(t *testing.T) {
	// Masked frame but no mask key bytes
	buf := []byte{0x81, 0x85, 0x01, 0x02} // need 4 bytes for mask, only 2
	_, _, err := zws.ParseFrame(buf)
	if err != iox.ErrWouldBlock {
		t.Fatalf("err=%v", err)
	}
}

func TestParseIncompletePayload(t *testing.T) {
	// Payload shorter than declared
	buf := []byte{0x81, 0x05, 'H', 'i'} // says 5 bytes, only 2 available
	_, _, err := zws.ParseFrame(buf)
	if err != iox.ErrWouldBlock {
		t.Fatalf("err=%v", err)
	}
}

func TestEncodeFrameLargePayload(t *testing.T) {
	payload := make([]byte, 70000)
	sz := zws.FrameSize(len(payload), false)
	dst := make([]byte, sz)
	n := zws.EncodeFrame(dst, true, zws.OpBinary, false, [4]byte{}, payload)
	if n != sz {
		t.Fatalf("encoded=%d, want %d", n, sz)
	}

	frame, _, err := zws.ParseFrame(dst[:n])
	if err != nil {
		t.Fatal(err)
	}
	if len(frame.Payload) != 70000 {
		t.Fatalf("payload len=%d", len(frame.Payload))
	}
}

func TestEncodeFrameMediumPayload(t *testing.T) {
	payload := make([]byte, 200)
	sz := zws.FrameSize(len(payload), false)
	dst := make([]byte, sz)
	n := zws.EncodeFrame(dst, true, zws.OpBinary, false, [4]byte{}, payload)
	if n != sz {
		t.Fatalf("encoded=%d, want %d", n, sz)
	}
}

func TestEncodeContinuation(t *testing.T) {
	// First fragment (FIN=0)
	p1 := []byte("hel")
	sz1 := zws.FrameSize(len(p1), false)
	dst1 := make([]byte, sz1)
	zws.EncodeFrame(dst1, false, zws.OpText, false, [4]byte{}, p1)

	// Continuation (FIN=1)
	p2 := []byte("lo")
	sz2 := zws.FrameSize(len(p2), false)
	dst2 := make([]byte, sz2)
	zws.EncodeFrame(dst2, true, zws.OpContinuation, false, [4]byte{}, p2)

	frame1, _, _ := zws.ParseFrame(dst1)
	if frame1.Fin {
		t.Fatal("first fragment should not have FIN")
	}
	if frame1.Opcode != zws.OpText {
		t.Fatalf("opcode=%d", frame1.Opcode)
	}

	frame2, _, _ := zws.ParseFrame(dst2)
	if !frame2.Fin {
		t.Fatal("continuation should have FIN")
	}
	if frame2.Opcode != zws.OpContinuation {
		t.Fatalf("opcode=%d", frame2.Opcode)
	}
}

func TestParseFrame64BitMSBSet(t *testing.T) {
	// RFC 6455 §5.2: 64-bit payload length MSB MUST be 0.
	// Build a frame with 127 length indicator and MSB set in the 8-byte length.
	buf := make([]byte, 10)
	buf[0] = 0x82 // FIN + binary
	buf[1] = 127  // 64-bit length follows
	binary.BigEndian.PutUint64(buf[2:], 0x8000000000000001)
	_, _, err := zws.ParseFrame(buf)
	if err == nil {
		t.Fatal("expected error for 64-bit length with MSB set")
	}
}
