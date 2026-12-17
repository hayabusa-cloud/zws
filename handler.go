// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import "context"

// Handler receives application-level WebSocket events.
type Handler interface {
	// HandleMessage receives a complete text or binary message. msg.Payload
	// is valid only for the callback unless the handler copies it.
	HandleMessage(ctx context.Context, conn *WsConn, msg Message)
	HandleClose(ctx context.Context, conn *WsConn, code uint16, reason []byte)
	HandleError(ctx context.Context, conn *WsConn, err error)
}
