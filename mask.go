// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"encoding/binary"
	"math/bits"
)

// MaskPayload applies the XOR masking operation in-place per RFC 6455 §5.3.
func MaskPayload(data []byte, key [4]byte) {
	maskBytes(data, data, key, 0)
}

// The spans must be identical or disjoint. The offset counts payload bytes
// already consumed in this frame, including earlier transport fragments.
func maskBytes(dst, src []byte, key [4]byte, offset uint64) {
	dst = dst[:len(src)]
	i := 0
	if len(src) >= 8 {
		// A whole word covers two key periods, so the tail keeps this phase.
		k := bits.RotateLeft32(binary.LittleEndian.Uint32(key[:]), -8*int(offset&3))
		mask := uint64(k)<<32 | uint64(k)
		for ; i <= len(src)-8; i += 8 {
			binary.LittleEndian.PutUint64(dst[i:], binary.LittleEndian.Uint64(src[i:])^mask)
		}
	}
	for ; i < len(src); i++ {
		dst[i] = src[i] ^ key[(offset+uint64(i))&3]
	}
}
