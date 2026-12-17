// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"bytes"
	"testing"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zws"
)

func TestMaskPayloadRoundTrip(t *testing.T) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	data := []byte("Hello, World!")
	original := bytes.Clone(data)

	zws.MaskPayload(data, key)
	if bytes.Equal(data, original) {
		t.Fatal("masking should change data")
	}

	zws.MaskPayload(data, key)
	if !bytes.Equal(data, original) {
		t.Fatalf("data=%q, want %q", data, original)
	}
}

func TestMaskPayloadEmpty(t *testing.T) {
	key := [4]byte{0x01, 0x02, 0x03, 0x04}
	data := []byte{}
	zws.MaskPayload(data, key)
	if len(data) != 0 {
		t.Fatal("expected empty")
	}
}

func TestMaskPayloadSingleByte(t *testing.T) {
	key := [4]byte{0xFF, 0x00, 0x00, 0x00}
	data := []byte{0x42}
	zws.MaskPayload(data, key)
	if data[0] != 0x42^0xFF {
		t.Fatalf("data[0]=%x", data[0])
	}
}

func TestMaskPayloadBytes(t *testing.T) {
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	var src [272]byte
	for i := range src {
		src[i] = byte(i)
	}
	for start := range 8 {
		for n := 0; n <= 256; n++ {
			got, want := src, src
			for i := range n {
				want[start+i] ^= key[i&3]
			}
			zws.MaskPayload(got[start:start+n], key)
			if got != want {
				t.Fatalf("start %d length %d", start, n)
			}
		}
	}
}

func TestCoreMaskAtEveryCut(t *testing.T) {
	// Build the wire bytes independently of the encoder under test.
	const size = 47
	wire := []byte{0x82, 0x80 | size, 0x37, 0xfa, 0x21, 0x3d}
	var payload [size]byte
	for i := range payload {
		payload[i] = byte(i)
		wire = append(wire, payload[i]^wire[2+i%4])
	}
	original := bytes.Clone(wire)
	var got []byte
	c := engine(t, zws.ServerRole, zws.Options{
		OnChunk: func(_ *zws.Conn, x zws.Chunk) { got = append(got, x.Data...) },
	})
	for cut := 0; cut < size; cut++ {
		got = got[:0]
		prefix := wire[:6+cut]
		if n, err := c.Input(prefix, 3); n != len(prefix) || err != iox.ErrWouldBlock {
			t.Fatalf("cut %d prefix: %d, %v", cut, n, err)
		}
		if n, err := c.Input(wire[len(prefix):], 1); n != size-cut || err != nil {
			t.Fatalf("cut %d suffix: %d, %v", cut, n, err)
		}
		if !bytes.Equal(got, payload[:]) || !bytes.Equal(wire, original) {
			t.Fatalf("cut %d: payload %x, wire %x", cut, got, wire)
		}
	}
}
