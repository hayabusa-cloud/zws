// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"errors"
	"testing"

	"code.hybscloud.com/zws"
)

func TestMsgReassemblySingleFrame(t *testing.T) {
	m := zws.NewMsgReassembly(1 << 20)
	payload := []byte("Hello, world")
	frame := zws.Frame{Fin: true, Opcode: zws.OpText, Payload: payload[:5]}
	msg, ok, err := m.Feed(frame)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected complete message")
	}
	if msg.Opcode != zws.OpText {
		t.Fatalf("opcode=%d", msg.Opcode)
	}
	if string(msg.Payload) != "Hello" {
		t.Fatalf("payload=%q", msg.Payload)
	}
	checkBorrowCapacity(t, msg.Payload)
	if &msg.Payload[0] != &payload[0] {
		t.Fatal("single-frame message does not borrow its input")
	}
}

func TestMsgReassemblyFragmented(t *testing.T) {
	m := zws.NewMsgReassembly(1 << 20)

	// First fragment
	_, ok, err := m.Feed(zws.Frame{Fin: false, Opcode: zws.OpBinary, Payload: []byte("hel")})
	if err != nil || ok {
		t.Fatal("expected incomplete")
	}

	// Continuation
	_, ok, err = m.Feed(zws.Frame{Fin: false, Opcode: zws.OpContinuation, Payload: []byte("lo ")})
	if err != nil || ok {
		t.Fatal("expected incomplete")
	}

	// Final continuation
	msg, ok, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpContinuation, Payload: []byte("world")})
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected complete")
	}
	if msg.Opcode != zws.OpBinary {
		t.Fatalf("opcode=%d", msg.Opcode)
	}
	if string(msg.Payload) != "hello world" {
		t.Fatalf("payload=%q", msg.Payload)
	}
	checkBorrowCapacity(t, msg.Payload)

	// The next message can still use the full reassembly buffer.
	_, ok, err = m.Feed(zws.Frame{Opcode: zws.OpBinary, Payload: []byte("a longer message")})
	if err != nil || ok {
		t.Fatalf("next fragment: complete=%t, err=%v", ok, err)
	}
	msg, ok, err = m.Feed(zws.Frame{Fin: true, Opcode: zws.OpContinuation, Payload: []byte("!")})
	if err != nil || !ok || string(msg.Payload) != "a longer message!" {
		t.Fatalf("next message: payload=%q, complete=%t, err=%v", msg.Payload, ok, err)
	}
}

func TestMsgReassemblyDataDuringFragment(t *testing.T) {
	m := zws.NewMsgReassembly(1 << 20)

	// Start fragment
	m.Feed(zws.Frame{Fin: false, Opcode: zws.OpText, Payload: []byte("start")})

	// Another data frame (not continuation) should be a protocol error
	_, _, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpText, Payload: []byte("bad")})
	if err == nil {
		t.Fatal("expected protocol violation")
	}
}

func TestMsgReassemblyTooLong(t *testing.T) {
	m := zws.NewMsgReassembly(10) // 10 byte limit

	_, _, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpText, Payload: make([]byte, 20)})
	if err == nil {
		t.Fatal("expected too long error")
	}
}

func TestMsgReassemblyRejectsInvalidUTF8Text(t *testing.T) {
	m := zws.NewMsgReassembly(1 << 20)
	_, _, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpText, Payload: []byte{0xff}})
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestMsgReassemblyRejectsInvalidUTF8FragmentedText(t *testing.T) {
	m := zws.NewMsgReassembly(1 << 20)
	_, ok, err := m.Feed(zws.Frame{Fin: false, Opcode: zws.OpText, Payload: []byte{0xe2}})
	if err != nil || ok {
		t.Fatalf("first fragment: ok=%v err=%v, want incomplete", ok, err)
	}
	_, _, err = m.Feed(zws.Frame{Fin: true, Opcode: zws.OpContinuation, Payload: []byte{0x28}})
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestMsgReassemblyTooLongFragmented(t *testing.T) {
	m := zws.NewMsgReassembly(10)

	m.Feed(zws.Frame{Fin: false, Opcode: zws.OpText, Payload: make([]byte, 8)})
	_, _, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpContinuation, Payload: make([]byte, 5)})
	if err == nil {
		t.Fatal("expected too long error on continuation")
	}
}

func TestMsgReassemblyTooLongFirstFragment(t *testing.T) {
	m := zws.NewMsgReassembly(5)
	_, _, err := m.Feed(zws.Frame{Fin: false, Opcode: zws.OpText, Payload: make([]byte, 10)})
	if err == nil {
		t.Fatal("expected too long on first fragment")
	}
}

func TestMsgReassemblyBufferFull(t *testing.T) {
	m := zws.NewMsgReassemblyBuffer(100, 4)
	_, _, err := m.Feed(zws.Frame{Fin: false, Opcode: zws.OpText, Payload: []byte("hello")})
	if !errors.Is(err, zws.ErrBufferFull) {
		t.Fatalf("err=%v, want ErrBufferFull", err)
	}
	if _, _, err := m.Feed(zws.Frame{Opcode: zws.OpText, Payload: []byte("hel")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpContinuation, Payload: []byte("lo")}); err != zws.ErrBufferFull {
		t.Fatal(err)
	}
	msg, ok, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpText, Payload: []byte("ok")})
	if err != nil || !ok || string(msg.Payload) != "ok" {
		t.Fatalf("next message %+v, complete %v, error %v", msg, ok, err)
	}
}

func TestMsgReassemblyContinuationWhileIdle(t *testing.T) {
	m := zws.NewMsgReassembly(1 << 20)
	_, _, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpContinuation, Payload: []byte("bad")})
	if err == nil {
		t.Fatal("expected protocol violation")
	}
}

func TestMsgReassemblyReuse(t *testing.T) {
	m := zws.NewMsgReassembly(1 << 20)

	// First message
	msg, ok, _ := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpText, Payload: []byte("first")})
	if !ok || string(msg.Payload) != "first" {
		t.Fatal("first message failed")
	}

	// Second message
	msg, ok, _ = m.Feed(zws.Frame{Fin: true, Opcode: zws.OpBinary, Payload: []byte("second")})
	if !ok || string(msg.Payload) != "second" {
		t.Fatal("second message failed")
	}
}

func TestMsgReassemblyReset(t *testing.T) {
	m := zws.NewMsgReassembly(1 << 20)

	// Start fragmenting
	m.Feed(zws.Frame{Fin: false, Opcode: zws.OpText, Payload: []byte("start")})

	// Reset
	m.Reset()

	// Should be able to start fresh
	msg, ok, _ := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpText, Payload: []byte("fresh")})
	if !ok || string(msg.Payload) != "fresh" {
		t.Fatal("reset didn't clear state")
	}
}

func TestMsgReassemblyZeroMaxSize(t *testing.T) {
	// maxSize=0 means unlimited
	m := zws.NewMsgReassembly(0)
	big := make([]byte, 100000)
	msg, ok, err := m.Feed(zws.Frame{Fin: true, Opcode: zws.OpBinary, Payload: big})
	if err != nil || !ok {
		t.Fatal("unlimited should accept large messages")
	}
	if len(msg.Payload) != 100000 {
		t.Fatalf("payload len=%d", len(msg.Payload))
	}
}

func TestMsgReassemblyNegativeSizesClamp(t *testing.T) {
	m := zws.NewMsgReassembly(-1)
	_, _, err := m.Feed(zws.Frame{Fin: false, Opcode: zws.OpText, Payload: []byte("x")})
	if !errors.Is(err, zws.ErrBufferFull) {
		t.Fatalf("err=%v, want ErrBufferFull", err)
	}

	m = zws.NewMsgReassemblyBuffer(10, -1)
	_, _, err = m.Feed(zws.Frame{Fin: false, Opcode: zws.OpText, Payload: []byte("x")})
	if !errors.Is(err, zws.ErrBufferFull) {
		t.Fatalf("err=%v, want ErrBufferFull", err)
	}
}
