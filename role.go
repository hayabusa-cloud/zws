// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

// Role is the local WebSocket endpoint role for RFC 6455 masking policy.
type Role uint8

const (
	// ServerRole receives masked client frames and sends unmasked frames.
	ServerRole Role = iota
	// ClientRole receives unmasked server frames and sends masked client frames.
	// Conn requires an explicit Mask provider; legacy WsConn only receives.
	ClientRole
)
