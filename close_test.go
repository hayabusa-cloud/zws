// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"bytes"
	"errors"
	"testing"

	"code.hybscloud.com/zws"
)

func TestParseClosePayloadEmpty(t *testing.T) {
	cp, err := zws.ParseClosePayload(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Code != 0 || cp.Reason != nil {
		t.Fatalf("empty close=%+v", cp)
	}
}

func TestParseClosePayloadNormal(t *testing.T) {
	payload := []byte{0x03, 0xE8, 'o', 'k', 0}
	cp, err := zws.ParseClosePayload(payload[:4])
	if err != nil {
		t.Fatal(err)
	}
	if cp.Code != 1000 {
		t.Fatalf("code=%d", cp.Code)
	}
	if string(cp.Reason) != "ok" {
		t.Fatalf("reason=%q", cp.Reason)
	}
	checkBorrowCapacity(t, cp.Reason)
	if &cp.Reason[0] != &payload[2] {
		t.Fatal("reason does not borrow the original payload")
	}
}

func TestParseClosePayloadCodeOnly(t *testing.T) {
	payload := []byte{0x03, 0xE9, 0}
	cp, err := zws.ParseClosePayload(payload[:2])
	if err != nil {
		t.Fatal(err)
	}
	if cp.Code != 1001 {
		t.Fatalf("code=%d", cp.Code)
	}
	if cp.Reason == nil || len(cp.Reason) != 0 {
		t.Fatalf("code-only reason=%#v", cp.Reason)
	}
	checkBorrowCapacity(t, cp.Reason)
}

func TestParseClosePayloadRejectsInvalidUTF8Reason(t *testing.T) {
	_, err := zws.ParseClosePayload([]byte{0x03, 0xE8, 0xff})
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want ErrProtocolViolation", err)
	}
}

func TestParseClosePayloadSingleByte(t *testing.T) {
	_, err := zws.ParseClosePayload([]byte{0x03})
	if err == nil {
		t.Fatal("expected protocol violation for single byte")
	}
}

func TestParseClosePayloadTooLong(t *testing.T) {
	payload := make([]byte, 126)
	payload[0] = 0x03
	payload[1] = 0xE8
	_, err := zws.ParseClosePayload(payload)
	if !errors.Is(err, zws.ErrPayloadLimit) {
		t.Fatalf("err=%v, want ErrPayloadLimit", err)
	}
}

func TestParseClosePayloadReserved1004(t *testing.T) {
	_, err := zws.ParseClosePayload([]byte{0x03, 0xEC}) // 1004
	if err == nil {
		t.Fatal("expected error for reserved code 1004")
	}
}

func TestParseClosePayloadReserved1005(t *testing.T) {
	_, err := zws.ParseClosePayload([]byte{0x03, 0xED}) // 1005
	if err == nil {
		t.Fatal("expected error for reserved code 1005")
	}
}

func TestParseClosePayloadReserved1006(t *testing.T) {
	_, err := zws.ParseClosePayload([]byte{0x03, 0xEE}) // 1006
	if err == nil {
		t.Fatal("expected error for code 1006")
	}
}

func TestParseClosePayloadReserved1015(t *testing.T) {
	_, err := zws.ParseClosePayload([]byte{0x03, 0xF7}) // 1015
	if err == nil {
		t.Fatal("expected error for code 1015")
	}
}

func TestParseClosePayloadTooLow(t *testing.T) {
	_, err := zws.ParseClosePayload([]byte{0x00, 0x64}) // 100
	if err == nil {
		t.Fatal("expected error for code < 1000")
	}
}

func TestParseClosePayloadUnregistered(t *testing.T) {
	_, err := zws.ParseClosePayload([]byte{0x08, 0x00}) // 2048
	if err == nil {
		t.Fatal("expected error for unregistered code 2048")
	}
}

func TestParseClosePayloadValidCodes(t *testing.T) {
	valid := []uint16{
		1000, 1001, 1002, 1003,
		1007, 1008, 1009, 1010, 1011,
		zws.CloseServiceRestart, zws.CloseTryAgainLater, zws.CloseBadGateway,
		3000, 3999, 4000, 4999,
	}
	for _, code := range valid {
		b := []byte{byte(code >> 8), byte(code)}
		_, err := zws.ParseClosePayload(b)
		if err != nil {
			t.Fatalf("code %d should be valid: %v", code, err)
		}
	}
}

func TestEncodeClosePayload(t *testing.T) {
	b, err := zws.EncodeClosePayload(nil, 1000, []byte("bye"))
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 5 {
		t.Fatalf("len=%d", len(b))
	}
	cp, err := zws.ParseClosePayload(b)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Code != 1000 || string(cp.Reason) != "bye" {
		t.Fatalf("code=%d reason=%q", cp.Code, cp.Reason)
	}
}

func TestEncodeClosePayloadOverlappingReason(t *testing.T) {
	for _, tc := range []struct {
		name     string
		capacity int
	}{
		{"reuse", 9},
		{"grow", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := []byte("PWhello..")
			out, err := zws.EncodeClosePayload(buf[:2:tc.capacity], zws.CloseNormal, buf[2:7])
			want := []byte("PW\x03\xe8hello")
			if err != nil || !bytes.Equal(out, want) {
				t.Fatalf("got %x, %v, want %x", out, err, want)
			}
		})
	}
}

func TestEncodeClosePayloadNoReason(t *testing.T) {
	b, err := zws.EncodeClosePayload(nil, 1001, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 2 {
		t.Fatalf("len=%d", len(b))
	}
}

func TestEncodeClosePayloadNoStatus(t *testing.T) {
	dst := []byte{1, 2, 3}
	b, err := zws.EncodeClosePayload(dst, zws.CloseNoStatus, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != len(dst) {
		t.Fatalf("len=%d, want %d", len(b), len(dst))
	}
	if string(b) != string(dst) {
		t.Fatalf("dst changed: got %v want %v", b, dst)
	}
	cp, err := zws.ParseClosePayload(b[len(dst):])
	if err != nil {
		t.Fatal(err)
	}
	if cp.Code != 0 || len(cp.Reason) != 0 {
		t.Fatalf("payload=%+v, want empty close payload", cp)
	}
}

func TestEncodeClosePayloadRejectsInvalidCode(t *testing.T) {
	dst := []byte{1, 2, 3}
	got, err := zws.EncodeClosePayload(dst, 999, nil)
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want %v", err, zws.ErrProtocolViolation)
	}
	if string(got) != string(dst) {
		t.Fatalf("dst changed: got %v want %v", got, dst)
	}
}

func TestEncodeClosePayloadRejectsNoStatusReason(t *testing.T) {
	_, err := zws.EncodeClosePayload(nil, zws.CloseNoStatus, []byte("x"))
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want %v", err, zws.ErrProtocolViolation)
	}
}

func TestEncodeClosePayloadRejectsOversizedReason(t *testing.T) {
	_, err := zws.EncodeClosePayload(nil, zws.CloseNormal, make([]byte, 124))
	if !errors.Is(err, zws.ErrPayloadLimit) {
		t.Fatalf("err=%v, want %v", err, zws.ErrPayloadLimit)
	}
}

func TestEncodeClosePayloadRejectsInvalidUTF8(t *testing.T) {
	_, err := zws.EncodeClosePayload(nil, zws.CloseNormal, []byte{0xff})
	if !errors.Is(err, zws.ErrProtocolViolation) {
		t.Fatalf("err=%v, want %v", err, zws.ErrProtocolViolation)
	}
}
