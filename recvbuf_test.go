// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import "testing"

func TestRecvBufWritePeek(t *testing.T) {
	b := newRecvBuf(64)
	if !b.write([]byte("hello")) {
		t.Fatal("write refused")
	}
	if string(b.peek()) != "hello" {
		t.Fatalf("peek=%q", b.peek())
	}
}

func TestRecvBufConsume(t *testing.T) {
	b := newRecvBuf(64)
	b.write([]byte("hello world"))
	b.consume(6)
	if string(b.peek()) != "world" {
		t.Fatalf("peek=%q", b.peek())
	}
}

func TestRecvBufConsumeAll(t *testing.T) {
	b := newRecvBuf(64)
	b.write([]byte("abc"))
	b.consume(3)
	if b.available() != 0 {
		t.Fatalf("available=%d", b.available())
	}
}

func TestRecvBufAutoCompact(t *testing.T) {
	b := newRecvBuf(16)
	b.write([]byte("0123456789ABCDEF"))
	b.consume(10)
	if b.available() != 6 {
		t.Fatalf("available=%d", b.available())
	}
	if b.free() < 10 {
		t.Fatalf("free=%d", b.free())
	}
}

func TestRecvBufRefusesBeforeCompaction(t *testing.T) {
	b := newRecvBuf(8)
	b.write([]byte("abcdef"))
	b.consume(2)
	if b.write([]byte("12345")) || b.rpos != 2 || b.wpos != 6 || string(b.peek()) != "cdef" {
		t.Fatalf("after refusal: positions %d..%d, bytes %q", b.rpos, b.wpos, b.peek())
	}
}

func TestRecvBufWriteFull(t *testing.T) {
	b := newRecvBuf(4)
	b.write([]byte("abcd"))
	if b.write([]byte("x")) || !b.write(nil) {
		t.Fatal("a full buffer must accept only empty input")
	}
}

func TestRecvBufWriteFitsAfterCompaction(t *testing.T) {
	b := newRecvBuf(8)
	b.write([]byte("abcdef"))
	b.consume(2)
	if !b.write([]byte("ghij")) {
		t.Fatal("write refused with sufficient space")
	}
	if string(b.peek()) != "cdefghij" {
		t.Fatalf("peek=%q", b.peek())
	}
}

func TestRecvBufReset(t *testing.T) {
	b := newRecvBuf(32)
	b.write([]byte("test"))
	b.reset()
	if b.available() != 0 || b.free() != 32 {
		t.Fatal("reset failed")
	}
}

func TestRecvBufCompactNoop(t *testing.T) {
	b := newRecvBuf(16)
	b.write([]byte("hello"))
	b.compact()
	if string(b.peek()) != "hello" {
		t.Fatalf("peek=%q", b.peek())
	}
}
