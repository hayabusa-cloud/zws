// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zws"
)

// Embed the shared wire vectors so the test binary can run on its own.
//
//go:embed spec/vectors/frames.json
var vectorBytes []byte

type sharedVectors struct {
	Frames []struct {
		Name    string `json:"name"`
		Encoded string `json:"encoded"`
		Fin     bool   `json:"fin"`
		Opcode  uint8  `json:"opcode"`
		Masked  bool   `json:"masked"`
		MaskKey string `json:"maskKey"`
		Payload string `json:"payload"`
	} `json:"frames"`
	Errors []struct {
		Name    string `json:"name"`
		Encoded string `json:"encoded"`
		Error   string `json:"error"`
	} `json:"errors"`
}

func loadSharedVectors(t *testing.T) sharedVectors {
	t.Helper()
	var vectors sharedVectors
	if err := json.Unmarshal(vectorBytes, &vectors); err != nil {
		t.Fatal(err)
	}
	return vectors
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSharedFrameVectors(t *testing.T) {
	vectors := loadSharedVectors(t)
	for _, vector := range vectors.Frames {
		encoded := mustHex(t, vector.Encoded)
		frame, consumed, err := zws.ParseFrame(encoded)
		if err != nil {
			t.Fatalf("%s: %v", vector.Name, err)
		}
		if consumed != len(encoded) {
			t.Fatalf("%s: consumed=%d want %d", vector.Name, consumed, len(encoded))
		}
		if frame.Fin != vector.Fin || frame.Opcode != vector.Opcode || frame.Masked != vector.Masked {
			t.Fatalf("%s: frame header mismatch: %+v", vector.Name, frame)
		}
		if hex.EncodeToString(frame.MaskKey[:]) != normalizeMaskKey(vector.MaskKey) {
			t.Fatalf("%s: mask key=%x want %s", vector.Name, frame.MaskKey, vector.MaskKey)
		}
		if hex.EncodeToString(frame.Payload) != vector.Payload {
			t.Fatalf("%s: payload=%x want %s", vector.Name, frame.Payload, vector.Payload)
		}
		var maskKey [4]byte
		if vector.MaskKey != "" {
			copy(maskKey[:], mustHex(t, vector.MaskKey))
		}
		dst := make([]byte, zws.FrameSize(len(frame.Payload), vector.Masked))
		n := zws.EncodeFrame(dst, vector.Fin, vector.Opcode, vector.Masked, maskKey, frame.Payload)
		if n != len(dst) {
			t.Fatalf("%s: encoded=%d want %d", vector.Name, n, len(dst))
		}
		if hex.EncodeToString(dst) != vector.Encoded {
			t.Fatalf("%s: encoded=%x want %s", vector.Name, dst, vector.Encoded)
		}
	}
}

func TestSharedFrameErrorVectors(t *testing.T) {
	vectors := loadSharedVectors(t)
	for _, vector := range vectors.Errors {
		_, _, err := zws.ParseFrame(mustHex(t, vector.Encoded))
		if !matchesVectorError(err, vector.Error) {
			t.Fatalf("%s: err=%v want %s", vector.Name, err, vector.Error)
		}
	}
}

func normalizeMaskKey(s string) string {
	if s == "" {
		return "00000000"
	}
	return s
}

func matchesVectorError(err error, code string) bool {
	switch code {
	case "would_block":
		return iox.IsWouldBlock(err)
	case "reserved_bits":
		return errors.Is(err, zws.ErrReservedBits)
	case "protocol_violation":
		return errors.Is(err, zws.ErrProtocolViolation)
	case "payload_limit":
		return errors.Is(err, zws.ErrPayloadLimit)
	default:
		return false
	}
}
