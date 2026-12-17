// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zws"
)

type testHandler struct {
	messages   []zws.Message
	closes     []uint16
	lastReason string
	errors     []error
}

func (h *testHandler) HandleMessage(_ context.Context, _ *zws.WsConn, msg zws.Message) {
	h.messages = append(h.messages, msg)
}

func (h *testHandler) HandleClose(_ context.Context, _ *zws.WsConn, code uint16, reason []byte) {
	h.closes = append(h.closes, code)
	h.lastReason = string(reason)
}

func (h *testHandler) HandleError(_ context.Context, _ *zws.WsConn, err error) {
	h.errors = append(h.errors, err)
}

type closeReplyHandler struct {
	closeErr error
	errors   []error
}

func (h *closeReplyHandler) HandleMessage(_ context.Context, _ *zws.WsConn, _ zws.Message) {}

func (h *closeReplyHandler) HandleClose(_ context.Context, conn *zws.WsConn, code uint16, reason []byte) {
	h.closeErr = conn.SendClose(code, reason)
}

func (h *closeReplyHandler) HandleError(_ context.Context, _ *zws.WsConn, err error) {
	h.errors = append(h.errors, err)
}

type copyingHandler struct {
	messages [][]byte
	errors   []error
}

func (h *copyingHandler) HandleMessage(_ context.Context, _ *zws.WsConn, msg zws.Message) {
	h.messages = append(h.messages, append([]byte(nil), msg.Payload...))
}

func (h *copyingHandler) HandleClose(_ context.Context, _ *zws.WsConn, _ uint16, _ []byte) {}

func (h *copyingHandler) HandleError(_ context.Context, _ *zws.WsConn, err error) {
	h.errors = append(h.errors, err)
}

func encodeTestFrame(fin bool, opcode uint8, payload []byte) []byte {
	key := [4]byte{0x11, 0x22, 0x33, 0x44}
	var b0 byte
	if fin {
		b0 = 0x80
	}
	b0 |= opcode
	out := []byte{b0}

	plen := len(payload)
	if plen < 126 {
		out = append(out, 0x80|byte(plen))
	} else if plen < 65536 {
		out = append(out, 0x80|126, byte(plen>>8), byte(plen))
	} else {
		out = append(out, 0x80|127)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(plen))
		out = append(out, buf[:]...)
	}
	out = append(out, key[:]...)
	for i, b := range payload {
		out = append(out, b^key[i&3])
	}
	return out
}

func TestWsConnCloseWithoutStatus(t *testing.T) {
	h := &testHandler{}
	c := zws.NewWsConn(1, h, 64, 64)
	c.FeedData(encodeTestFrame(true, zws.OpClose, nil))
	if len(h.closes) != 1 || h.closes[0] != zws.CloseNoStatus || h.lastReason != "" {
		t.Fatalf("close codes %v, reason %q", h.closes, h.lastReason)
	}
}

func TestWsConnSingleMessage(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	frame := encodeTestFrame(true, 0x1, []byte("hello"))
	wc.FeedData(frame)

	if len(h.messages) != 1 {
		t.Fatalf("messages=%d", len(h.messages))
	}
	if string(h.messages[0].Payload) != "hello" {
		t.Fatalf("payload=%q", h.messages[0].Payload)
	}
}

func TestWsConnFragmentedMessage(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	// Fragment 1: text, not final
	f1 := encodeTestFrame(false, 0x1, []byte("hel"))
	// Fragment 2: continuation, final
	f2 := encodeTestFrame(true, 0x0, []byte("lo"))

	wc.FeedData(f1)
	if len(h.messages) != 0 {
		t.Fatal("should not have message yet")
	}
	wc.FeedData(f2)
	if len(h.messages) != 1 {
		t.Fatalf("messages=%d", len(h.messages))
	}
	if string(h.messages[0].Payload) != "hello" {
		t.Fatalf("payload=%q", h.messages[0].Payload)
	}
}

func TestWsConnMultipleFramesInSingleBuffer(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	f1 := encodeTestFrame(true, 0x1, []byte("one"))
	f2 := encodeTestFrame(true, 0x1, []byte("two"))
	buf := append(f1, f2...)
	wc.FeedData(buf)

	if len(h.messages) != 2 {
		t.Fatalf("messages=%d", len(h.messages))
	}
}

func TestWsConnPayloadSurvivesConsumeCompactionUntilCallback(t *testing.T) {
	h := &copyingHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 8192)

	first := bytes.Repeat([]byte{'A'}, 5000)
	second := []byte("BBBB")
	wire := append(encodeTestFrame(true, zws.OpBinary, first), encodeTestFrame(true, zws.OpBinary, second)...)

	if err := wc.FeedData(wire); err != nil {
		t.Fatal(err)
	}
	if len(h.messages) != 2 {
		t.Fatalf("messages=%d, want 2", len(h.messages))
	}
	if !bytes.Equal(h.messages[0], first) {
		t.Fatalf("first payload prefix=%q, want %q", h.messages[0][:8], first[:8])
	}
	if !bytes.Equal(h.messages[1], second) {
		t.Fatalf("second payload=%q, want %q", h.messages[1], second)
	}
}

func TestWsConnCloseFrame(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	closePayload := make([]byte, 2)
	binary.BigEndian.PutUint16(closePayload, 1000)
	frame := encodeTestFrame(true, 0x8, closePayload)
	if err := wc.FeedData(frame); err != nil {
		t.Fatal(err)
	}

	// Peer-initiated close: stays at Closing until we send close response
	if wc.Phase != zws.WsPhaseClosing {
		t.Fatalf("phase=%d, want Closing", wc.Phase)
	}
	if len(h.closes) != 1 || h.closes[0] != 1000 {
		t.Fatalf("closes=%v", h.closes)
	}
	var sent []byte
	wc.SetWriteFunc(func(data []byte) error {
		sent = append(sent, data...)
		return nil
	})
	if err := wc.SendClose(h.closes[0], nil); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(sent, []byte{0x88, 2, 0x03, 0xe8}) || wc.Phase != zws.WsPhaseClosed {
		t.Fatalf("deferred response %x, phase %v, want normal Close and Closed", sent, wc.Phase)
	}
}

func TestWsConnPeerCloseCanBeAnswered(t *testing.T) {
	h := &closeReplyHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	var sent []byte
	wc.SetWriteFunc(func(data []byte) error {
		sent = append(sent, data...)
		return nil
	})

	closePayload := make([]byte, 2)
	binary.BigEndian.PutUint16(closePayload, zws.CloseNormal)
	frame := encodeTestFrame(true, zws.OpClose, closePayload)
	err := wc.FeedData(frame)
	if err != nil {
		t.Fatal(err)
	}
	if h.closeErr != nil {
		t.Fatalf("close response error=%v", h.closeErr)
	}
	if wc.Phase != zws.WsPhaseClosed {
		t.Fatalf("phase=%d, want Closed", wc.Phase)
	}
	if len(sent) != 4 {
		t.Fatalf("sent len=%d, want 4", len(sent))
	}
	if sent[0] != 0x88 {
		t.Fatalf("first byte=%#02x, want 0x88", sent[0])
	}
	if binary.BigEndian.Uint16(sent[2:4]) != zws.CloseNormal {
		t.Fatalf("sent close code=%d, want %d", binary.BigEndian.Uint16(sent[2:4]), zws.CloseNormal)
	}
}

func TestWsConnLateDataAfterPeerCloseRejected(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	closePayload := make([]byte, 2)
	binary.BigEndian.PutUint16(closePayload, zws.CloseNormal)
	if err := wc.FeedData(encodeTestFrame(true, zws.OpClose, closePayload)); err != nil {
		t.Fatal(err)
	}
	if wc.Phase != zws.WsPhaseClosing {
		t.Fatalf("phase=%d, want Closing", wc.Phase)
	}

	err := wc.FeedData(encodeTestFrame(true, zws.OpText, []byte("late")))
	if !errors.Is(err, zws.ErrClosed) {
		t.Fatalf("err=%v, want ErrClosed", err)
	}
	if len(h.messages) != 0 {
		t.Fatalf("messages=%v, want none after peer close", h.messages)
	}
	if len(h.errors) == 0 || !errors.Is(h.errors[len(h.errors)-1], zws.ErrClosed) {
		t.Fatalf("errors=%v, want ErrClosed", h.errors)
	}
}

func TestWsConnReportsOnlyFirstPeerClose(t *testing.T) {
	first := encodeTestFrame(true, zws.OpClose, []byte("\x03\xe8first"))
	second := encodeTestFrame(true, zws.OpClose, []byte("\x03\xe9second"))
	for _, tc := range []struct {
		name       string
		localFirst bool
		separate   bool
		suffix     []byte
	}{
		{"deferred reply, same batch", false, false, second},
		{"deferred reply, separate calls", false, true, second},
		{"local close first, same batch", true, false, second},
		{"local close first, separate calls", true, true, second},
		{"partial header, same batch", false, false, second[:1]},
		{"partial header, separate calls", false, true, second[:1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &testHandler{}
			wc := zws.NewWsConn(1, h, 64, 64)
			writes := 0
			wc.SetWriteFunc(func([]byte) error {
				writes++
				return nil
			})
			if tc.localFirst {
				if err := wc.SendClose(zws.CloseNormal, nil); err != nil {
					t.Fatal(err)
				}
			}
			input := tc.suffix
			if tc.separate {
				if err := wc.FeedData(first); err != nil {
					t.Fatal(err)
				}
			} else {
				input = append(append([]byte(nil), first...), tc.suffix...)
			}
			if err := wc.FeedData(input); err != zws.ErrClosed {
				t.Errorf("trailing input returned %v, want ErrClosed", err)
			}
			if len(h.closes) != 1 || h.closes[0] != zws.CloseNormal || h.lastReason != "first" {
				t.Errorf("close codes %v, last reason %q", h.closes, h.lastReason)
			}
			if len(h.errors) != 1 || h.errors[0] != zws.ErrClosed {
				t.Errorf("error callbacks %v, want [ErrClosed]", h.errors)
			}
			if !tc.localFirst {
				if wc.Phase != zws.WsPhaseClosing {
					t.Fatalf("before reply: phase %v, want Closing", wc.Phase)
				}
				if err := wc.SendClose(zws.CloseNormal, nil); err != nil {
					t.Fatal(err)
				}
			}
			if wc.Phase != zws.WsPhaseClosed || writes != 1 {
				t.Errorf("final phase %v, writes %d", wc.Phase, writes)
			}
		})
	}
}

func TestWsConnPingAfterPeerCloseRejected(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	var sent []byte
	wc.SetWriteFunc(func(data []byte) error {
		sent = append(sent, data...)
		return nil
	})

	closePayload := make([]byte, 2)
	binary.BigEndian.PutUint16(closePayload, zws.CloseNormal)
	if err := wc.FeedData(encodeTestFrame(true, zws.OpClose, closePayload)); err != nil {
		t.Fatal(err)
	}

	err := wc.FeedData(encodeTestFrame(true, zws.OpPing, []byte("ping")))
	if !errors.Is(err, zws.ErrClosed) {
		t.Fatalf("err=%v, want ErrClosed", err)
	}
	if len(sent) != 0 {
		t.Fatalf("sent=%x, want no pong after peer close", sent)
	}
}

func TestWsConnPingFrame(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	frame := encodeTestFrame(true, 0x9, []byte("ping"))
	wc.FeedData(frame)

	// Ping should not produce messages or closes
	if len(h.messages) != 0 || len(h.closes) != 0 {
		t.Fatal("ping should not trigger message or close")
	}
}

func TestWsConnPartialFrame(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	// Send only first byte of a 5-byte text frame
	full := encodeTestFrame(true, 0x1, []byte("hello"))
	wc.FeedData(full[:1])
	if len(h.messages) != 0 {
		t.Fatal("partial frame should not deliver")
	}

	// Send the rest
	wc.FeedData(full[1:])
	if len(h.messages) != 1 {
		t.Fatalf("messages=%d", len(h.messages))
	}
}

func TestWsConnFeedDataBufferFull(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 16) // tiny 16-byte buffer

	big := make([]byte, 32)
	frame := encodeTestFrame(true, 0x2, big)
	err := wc.FeedData(frame)
	if err != zws.ErrBufferFull {
		t.Fatalf("expected ErrBufferFull, got %v", err)
	}
	if len(h.errors) != 1 || !errors.Is(h.errors[0], zws.ErrBufferFull) {
		t.Fatalf("errors=%v, want ErrBufferFull", h.errors)
	}
}

func TestWsConnFeedDataRetriesAfterCapacityRefusal(t *testing.T) {
	first := encodeTestFrame(true, zws.OpText, []byte("one"))
	second := encodeTestFrame(true, zws.OpText, []byte("two"))
	third := encodeTestFrame(true, zws.OpText, []byte("three"))
	h := &copyingHandler{}
	wc := zws.NewWsConn(1, h, 64, len(first)+len(second))

	// Leave the first two bytes of the second frame in the receive buffer.
	if err := wc.FeedData(append(first, second[:2]...)); err != nil {
		t.Fatal(err)
	}
	batch := append(second[2:], third...)
	if err := wc.FeedData(batch); err != zws.ErrBufferFull {
		t.Fatalf("oversized batch: got %v, want ErrBufferFull", err)
	}
	if len(h.errors) != 1 || h.errors[0] != zws.ErrBufferFull || len(h.messages) != 1 {
		t.Fatalf("after refusal: errors %v, messages %q", h.errors, h.messages)
	}
	for _, part := range [][]byte{second[2:], third} {
		if err := wc.FeedData(part); err != nil {
			t.Fatalf("retry: %v", err)
		}
	}
	if len(h.messages) != 3 || string(h.messages[0]) != "one" || string(h.messages[1]) != "two" || string(h.messages[2]) != "three" {
		t.Fatalf("delivered %q, want one, two, three", h.messages)
	}
}

func TestWsConnFeedDataDeliversBeforeReassemblyError(t *testing.T) {
	h := &copyingHandler{}
	wc := zws.NewWsConn(1, h, 64, 64, zws.WithConnReassemblyBufCap(2))
	batch := encodeTestFrame(true, zws.OpText, []byte("one"))
	batch = append(batch, encodeTestFrame(false, zws.OpText, []byte("two"))...)
	if err := wc.FeedData(batch); err != zws.ErrBufferFull {
		t.Fatalf("reassembly: got %v, want ErrBufferFull", err)
	}
	if len(h.messages) != 1 || string(h.messages[0]) != "one" || len(h.errors) != 1 || h.errors[0] != zws.ErrBufferFull {
		t.Fatalf("after reassembly error: messages %q, errors %v", h.messages, h.errors)
	}
}

func TestWsConnFeedDataReservedBits(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	// Build a frame with RSV1 bit set (0x40) — protocol violation
	raw := []byte{0x81 | 0x40, 0x02, 'h', 'i'}
	err := wc.FeedData(raw)
	if err != zws.ErrReservedBits {
		t.Fatalf("expected ErrReservedBits, got %v", err)
	}
}

func TestWsConnRejectsUnmaskedClientFrame(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	err := wc.FeedData([]byte{0x81, 0x02, 'h', 'i'})
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
	if len(h.errors) != 1 {
		t.Fatalf("errors=%d, want 1", len(h.errors))
	}
}

func TestWsConnRejectsInvalidUTF8Text(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	err := wc.FeedData(encodeTestFrame(true, zws.OpText, []byte{0xff}))
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
	if len(h.messages) != 0 {
		t.Fatalf("messages=%v, want none", h.messages)
	}
	if len(h.errors) != 1 || !errors.Is(h.errors[0], zws.ErrProtocolViolation) {
		t.Fatalf("errors=%v, want ErrProtocolViolation", h.errors)
	}
}

func TestWsConnClientRoleAcceptsUnmaskedServerFrame(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096, zws.WithConnRole(zws.ClientRole))

	err := wc.FeedData([]byte{0x81, 0x02, 'h', 'i'})
	if err != nil {
		t.Fatal(err)
	}
	if len(h.messages) != 1 || string(h.messages[0].Payload) != "hi" {
		t.Fatalf("messages=%v", h.messages)
	}
}

func TestWsConnClientRoleRejectsMaskedFrame(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096, zws.WithConnRole(zws.ClientRole))

	err := wc.FeedData(encodeTestFrame(true, zws.OpText, []byte("hi")))
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnUnknownRoleRejectsFrame(t *testing.T) {
	h := &testHandler{}
	c := zws.NewWsConn(1, h, 64, 64, zws.WithConnRole(zws.Role(2)))
	if err := c.FeedData(encodeTestFrame(true, zws.OpText, []byte("hi"))); err != zws.ErrProtocolViolation || len(h.messages) != 0 {
		t.Fatalf("unknown role delivered %d messages, error %v", len(h.messages), err)
	}
}

func TestWsConnContextOption(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "value")
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096, zws.WithConnContext(ctx))
	if got := wc.Context().Value(key{}); got != "value" {
		t.Fatalf("context value=%v", got)
	}
	wc.SetContext(nil)
	if wc.Context() == nil {
		t.Fatal("context must never be nil")
	}
	var zero zws.WsConn
	if zero.Context() == nil {
		t.Fatal("zero connection context must not be nil")
	}
}

func TestWsConnNegativeBufferOptionsClamp(t *testing.T) {
	wc := zws.NewWsConn(
		1,
		&testHandler{},
		0,
		-1,
		zws.WithConnContext(nil),
		zws.WithConnSendBufCap(-1),
		zws.WithConnReassemblyBufCap(-1),
	)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendMessage(zws.OpText, nil)
	if !errors.Is(err, zws.ErrBufferFull) {
		t.Fatalf("err=%v, want ErrBufferFull", err)
	}
	if err := wc.FeedData(encodeTestFrame(true, zws.OpBinary, nil)); err != zws.ErrBufferFull {
		t.Fatalf("receive with no capacity returned %v", err)
	}
}

func TestWsConnSetWriteFunc(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	var sent []byte
	wc.SetWriteFunc(func(data []byte) error {
		checkBorrowCapacity(t, data)
		sent = append(sent, data...)
		return nil
	})

	err := wc.SendMessage(zws.OpText, []byte("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if len(sent) == 0 {
		t.Fatal("nothing sent")
	}
	// Verify it's a valid text frame: FIN|Text opcode
	if sent[0] != 0x81 {
		t.Fatalf("first byte=%#02x, want 0x81", sent[0])
	}
}

func TestWsConnSendMessageNoWriteFunc(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	err := wc.SendMessage(zws.OpText, []byte("hi"))
	if err != zws.ErrClosed {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestWsConnSendMessageAfterClose(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	wc.Phase = zws.WsPhaseClosed

	err := wc.SendMessage(zws.OpBinary, []byte{0x01})
	if err != zws.ErrClosed {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestWsConnSendMessageRejectsInvalidOpcode(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendMessage(zws.OpPing, nil)
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnSendMessageRejectsInvalidUTF8Text(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendMessage(zws.OpText, []byte{0xff})
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnSendMessageBufferFull(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096, zws.WithConnSendBufCap(1))
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendMessage(zws.OpText, []byte("hi"))
	if !errors.Is(err, zws.ErrBufferFull) {
		t.Fatalf("err=%v, want ErrBufferFull", err)
	}
}

func TestWsConnClientRoleSendRejected(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096, zws.WithConnRole(zws.ClientRole))
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendMessage(zws.OpText, []byte("hi"))
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnSendClose(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	var sent []byte
	wc.SetWriteFunc(func(data []byte) error {
		sent = append(sent, data...)
		return nil
	})

	err := wc.SendClose(zws.CloseNormal, []byte("bye"))
	if err != nil {
		t.Fatal(err)
	}
	if wc.Phase != zws.WsPhaseClosing {
		t.Fatalf("phase=%d, want Closing", wc.Phase)
	}
	// Verify close frame: FIN|Close (0x88)
	if sent[0] != 0x88 {
		t.Fatalf("first byte=%#02x, want 0x88", sent[0])
	}
}

func TestWsConnSendCloseNoStatus(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)

	var sent []byte
	wc.SetWriteFunc(func(data []byte) error {
		sent = append(sent, data...)
		return nil
	})

	err := wc.SendClose(zws.CloseNoStatus, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(sent) != 2 {
		t.Fatalf("len(sent)=%d, want 2", len(sent))
	}
	if sent[0] != 0x88 || sent[1] != 0x00 {
		t.Fatalf("close frame=%x, want 8800", sent)
	}
}

func TestWsConnSendCloseInvalidCode(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendClose(999, nil)
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnSendCloseRejectsNoStatusReason(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendClose(zws.CloseNoStatus, []byte("x"))
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnSendCloseRejectsInvalidUTF8Reason(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendClose(zws.CloseNormal, []byte{0xff})
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnSendCloseReasonTooLong(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendClose(zws.CloseNormal, make([]byte, 124))
	if !errors.Is(err, zws.ErrPayloadLimit) {
		t.Fatalf("err=%v, want ErrPayloadLimit", err)
	}
}

func TestWsConnSendCloseBufferFull(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096, zws.WithConnSendBufCap(1))
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendClose(zws.CloseNormal, nil)
	if !errors.Is(err, zws.ErrBufferFull) {
		t.Fatalf("err=%v, want ErrBufferFull", err)
	}
}

func TestWsConnSendCloseWriteErrorPreservesRetry(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)
	writeErr := errors.New("write failed")
	calls := 0
	wc.SetWriteFunc(func(data []byte) error {
		calls++
		if calls == 1 {
			return writeErr
		}
		return nil
	})

	err := wc.SendClose(zws.CloseNormal, nil)
	if !errors.Is(err, writeErr) {
		t.Fatalf("err=%v, want writeErr", err)
	}
	if wc.Phase != zws.WsPhaseOpen {
		t.Fatalf("phase=%d, want Open after failed write", wc.Phase)
	}
	err = wc.SendClose(zws.CloseNormal, nil)
	if err != nil {
		t.Fatal(err)
	}
	if wc.Phase != zws.WsPhaseClosing {
		t.Fatalf("phase=%d, want Closing after retry", wc.Phase)
	}
	if calls != 2 {
		t.Fatalf("calls=%d, want 2", calls)
	}
}

func TestWsConnClientRoleCloseRejected(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096, zws.WithConnRole(zws.ClientRole))
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendClose(zws.CloseNormal, nil)
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnSendCloseNoWriteFunc(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	err := wc.SendClose(zws.CloseNormal, nil)
	if err != zws.ErrClosed {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestWsConnSendPong(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	var sent []byte
	wc.SetWriteFunc(func(data []byte) error {
		sent = append(sent, data...)
		return nil
	})

	err := wc.SendPong([]byte("pong"))
	if err != nil {
		t.Fatal(err)
	}
	// Verify pong frame: FIN|Pong (0x8A)
	if sent[0] != 0x8A {
		t.Fatalf("first byte=%#02x, want 0x8A", sent[0])
	}
}

func TestWsConnSendPongTooLarge(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendPong(make([]byte, 126))
	if !errors.Is(err, zws.ErrPayloadLimit) {
		t.Fatalf("err=%v, want ErrPayloadLimit", err)
	}
}

func TestWsConnSendPongBufferFull(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096, zws.WithConnSendBufCap(1))
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendPong(nil)
	if !errors.Is(err, zws.ErrBufferFull) {
		t.Fatalf("err=%v, want ErrBufferFull", err)
	}
}

func TestWsConnClientRolePongRejected(t *testing.T) {
	wc := zws.NewWsConn(1, &testHandler{}, 1<<20, 4096, zws.WithConnRole(zws.ClientRole))
	wc.SetWriteFunc(func(data []byte) error { return nil })
	err := wc.SendPong(nil)
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestWsConnSendPongNoWriteFunc(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	err := wc.SendPong(nil)
	if err != zws.ErrClosed {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestWsConnSendPongClosed(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })
	wc.Phase = zws.WsPhaseClosed

	err := wc.SendPong(nil)
	if err != zws.ErrClosed {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestWsConnPingAutoPong(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	var sent []byte
	wc.SetWriteFunc(func(data []byte) error {
		sent = append(sent, data...)
		return nil
	})

	frame := encodeTestFrame(true, 0x9, []byte("ping"))
	wc.FeedData(frame)

	// Should have auto-sent pong with echoed payload
	if len(sent) == 0 {
		t.Fatal("expected auto-pong")
	}
	if sent[0] != 0x8A {
		t.Fatalf("first byte=%#02x, want 0x8A (pong)", sent[0])
	}
	// Payload should be "ping"
	payloadLen := int(sent[1] & 0x7F)
	if payloadLen != 4 {
		t.Fatalf("pong payload len=%d, want 4", payloadLen)
	}
	if string(sent[2:6]) != "ping" {
		t.Fatalf("pong payload=%q, want %q", sent[2:6], "ping")
	}
}

func TestWsConnRetriesBlockedAutoPong(t *testing.T) {
	for _, size := range []int{0, 125} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			h := &testHandler{}
			wc := zws.NewWsConn(1, h, 256, 256)
			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i)
			}
			blocked := fmt.Errorf("writer busy: %w", iox.ErrWouldBlock)
			writes := 0
			wc.SetWriteFunc(func(wire []byte) error {
				f, n, err := zws.ParseFrame(wire)
				if err != nil || n != len(wire) || !f.Fin || f.Masked || f.Opcode != zws.OpPong || !bytes.Equal(f.Payload, payload) {
					t.Fatalf("Pong attempt %d: %x, %v", writes+1, wire, err)
				}
				writes++
				switch writes {
				case 1:
					return iox.ErrWouldBlock
				case 2:
					return blocked
				}
				return nil
			})
			batch := encodeTestFrame(true, zws.OpBinary, nil)
			batch = append(batch, encodeTestFrame(true, zws.OpPing, payload)...)
			batch = append(batch, encodeTestFrame(true, zws.OpText, nil)...)
			if err := wc.FeedData(batch); err != iox.ErrWouldBlock {
				t.Fatalf("first attempt: %v", err)
			}
			clear(batch)
			if err := wc.FeedData(nil); err != blocked {
				t.Fatalf("second attempt: %v, want the wrapped refusal", err)
			}
			if len(h.messages) != 1 || h.messages[0].Opcode != zws.OpBinary {
				t.Fatalf("messages before successful Pong: %v", h.messages)
			}
			if err := wc.FeedData(nil); err != nil {
				t.Fatal(err)
			}
			if err := wc.FeedData(nil); err != nil {
				t.Fatal(err)
			}
			if writes != 3 || len(h.messages) != 2 || h.messages[1].Opcode != zws.OpText {
				t.Fatalf("writes %d, messages %v", writes, h.messages)
			}
		})
	}
}

func TestWsConnPongFrame(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	frame := encodeTestFrame(true, 0xA, []byte("pong"))
	wc.FeedData(frame)

	// Pong is a no-op
	if len(h.messages) != 0 || len(h.closes) != 0 {
		t.Fatal("pong should be ignored")
	}
}

func TestWsConnInvalidClosePayload(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)

	// 1-byte close payload is a protocol violation per RFC 6455 §7.1.6
	frame := encodeTestFrame(true, 0x8, []byte{0x42})
	wc.FeedData(frame)

	// Invalid close payload should be silently discarded
	if len(h.closes) != 0 {
		t.Fatal("invalid close should not trigger handler")
	}
	// Phase should NOT change
	if wc.Phase != zws.WsPhaseOpen {
		t.Fatalf("phase=%d, want Open", wc.Phase)
	}
}

func TestWsConnCloseHandshakeWeInitiated(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })

	// We initiate close
	wc.SendClose(zws.CloseNormal, nil)
	if wc.Phase != zws.WsPhaseClosing {
		t.Fatalf("phase=%d after SendClose, want Closing", wc.Phase)
	}

	// Peer responds with close — handshake completes
	closePayload := make([]byte, 2)
	binary.BigEndian.PutUint16(closePayload, 1000)
	frame := encodeTestFrame(true, 0x8, closePayload)
	wc.FeedData(frame)

	if wc.Phase != zws.WsPhaseClosed {
		t.Fatalf("phase=%d after peer close, want Closed", wc.Phase)
	}
	err := wc.FeedData(encodeTestFrame(true, zws.OpText, []byte("late")))
	if !errors.Is(err, zws.ErrClosed) {
		t.Fatalf("err=%v, want ErrClosed", err)
	}
	if len(h.messages) != 0 {
		t.Fatalf("messages=%v, want none after Closed", h.messages)
	}
}

func TestWsConnSendCloseDuplicate(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)
	wc.SetWriteFunc(func(data []byte) error { return nil })

	// First close succeeds
	err := wc.SendClose(zws.CloseNormal, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Second close should fail
	err = wc.SendClose(zws.CloseNormal, nil)
	if err != zws.ErrClosed {
		t.Fatalf("expected ErrClosed on duplicate close, got %v", err)
	}
}

func TestWsConnPeerCloseFailedResponseStaysClosing(t *testing.T) {
	h := &closeReplyHandler{}
	wc := zws.NewWsConn(1, h, 1<<20, 4096)
	writeErr := errors.New("write failed")
	writes := 0
	wc.SetWriteFunc(func([]byte) error {
		writes++
		if writes == 1 {
			return writeErr
		}
		return nil
	})

	closePayload := make([]byte, 2)
	binary.BigEndian.PutUint16(closePayload, zws.CloseNormal)
	err := wc.FeedData(encodeTestFrame(true, zws.OpClose, closePayload))
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(h.closeErr, writeErr) {
		t.Fatalf("closeErr=%v, want writeErr", h.closeErr)
	}
	if err := wc.FeedData(encodeTestFrame(true, zws.OpClose, closePayload)); err != zws.ErrClosed || writes != 1 {
		t.Fatalf("second peer Close after failed reply: error %v, writes %d", err, writes)
	}
	if wc.Phase != zws.WsPhaseClosing {
		t.Fatalf("phase=%d, want Closing", wc.Phase)
	}
	if err := wc.SendClose(zws.CloseNormal, nil); err != nil {
		t.Fatal(err)
	}
	if wc.Phase != zws.WsPhaseClosed || writes != 2 {
		t.Fatalf("after retry: phase=%v, writes=%d, want Closed and two attempts", wc.Phase, writes)
	}
	if err := wc.SendClose(zws.CloseNormal, nil); err != zws.ErrClosed || writes != 2 {
		t.Fatalf("duplicate reply: err=%v, writes=%d", err, writes)
	}
}

func TestWsConnFeedDataIncompleteFrame(t *testing.T) {
	h := &testHandler{}
	wc := zws.NewWsConn(42, h, zws.DefaultMaxMsgSize, zws.DefaultRecvBufCap)

	// Feed a 2-byte header that declares payloadLen=126 (extended 16-bit length)
	// but don't include the 2 extension bytes — triggers ErrWouldBlock inside
	// ParseFrame after the initial len(buf)>=2 check passes.
	data := []byte{0x81, 0x7E} // fin=1, opcode=text, masked=0, payloadLen=126
	err := wc.FeedData(data)
	if err != nil {
		t.Fatalf("expected nil (ErrWouldBlock is not fatal), got %v", err)
	}
}
