// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

// Defaults for the synchronous WsConn compatibility adapter.
const (
	DefaultRecvBufCap       = 8192
	DefaultMaxMsgSize       = 1 << 20
	DefaultSendBufCap       = DefaultMaxMsgSize + 10
	DefaultReassemblyBufCap = DefaultMaxMsgSize
)
