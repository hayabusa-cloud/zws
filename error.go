// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import "errors"

// WebSocket errors.
var (
	ErrPayloadLimit      = errors.New("zws: payload exceeds limit")
	ErrReservedBits      = errors.New("zws: reserved bits set")
	ErrBufferFull        = errors.New("zws: buffer full")
	ErrClosed            = errors.New("zws: connection closed")
	ErrProtocolViolation = errors.New("zws: protocol violation")
)
