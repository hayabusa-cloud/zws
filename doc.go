// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package zws implements the WebSocket protocol (RFC 6455) for clients and
// servers over an established, ordered transport. On Linux, code.hybscloud.com/zws/urex
// opens and serves HTTP/2 tunnels (RFC 8441) on an existing zh2/urex owner.
// The server package code.hybscloud.com/zws/upgrade accepts HTTP/1.1
// WebSocket Upgrade on a dedicated urex listener.
//
// [NewConn] reserves bounded storage. Feed read-only fragments to [Conn.Input].
// [Chunk] data is borrowed for the callback and provisional until End.
// Set [Options].AssemblyBytes to receive complete, validated messages instead.
// Clients must supply a fresh, unpredictable masking key for every frame.
//
// [Conn.Send] copies the payload on success. A partial write leaves the unsent
// suffix in [Output.Bytes]. Return each [Ticket] once its local result is final.
// Serialize all calls on a connection, its tickets and its output.
//
// [ParseFrame] unmasks in place. [EncodeFrame] writes into caller storage.
// [WsConn] provides a synchronous compatibility API. Applications supply
// secure transport separately. Neither native binding negotiates compression.
package zws
