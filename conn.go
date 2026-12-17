// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"context"
	"encoding/binary"
	"unicode/utf8"

	"code.hybscloud.com/iox"
)

// WriteFunc sends one WebSocket frame to the transport. The length and capacity
// of data both equal the encoded frame size. It is borrowed for the call.
// Implementations that retain bytes must copy them before returning. Return
// [iox.ErrWouldBlock] only when the transport accepted none of the frame.
type WriteFunc func(data []byte) error

// WsConn is the synchronous complete-message compatibility adapter. Its writer
// must consume or copy bytes before returning; it cannot retain asynchronous
// transport output. Use Conn for incremental client/server execution.
type WsConn struct {
	StreamID      uint32
	recv          recvBuf
	msg           *MsgReassembly
	Phase         WsPhase
	handler       Handler
	writeFn       WriteFunc
	ctx           context.Context
	role          Role
	sendBuf       []byte
	closeSent     bool
	closeReceived bool
}

type connConfig struct {
	ctx              context.Context
	role             Role
	sendBufCap       int
	reassemblyBufCap int
}

// ConnOption configures a WebSocket connection state object.
type ConnOption func(*connConfig)

// WithConnContext sets the context passed to application callbacks.
func WithConnContext(ctx context.Context) ConnOption {
	return func(c *connConfig) { c.ctx = ctx }
}

// WithConnRole sets the local endpoint role for masking policy.
func WithConnRole(role Role) ConnOption {
	return func(c *connConfig) { c.role = role }
}

// WithConnSendBufCap sets the connection-owned send scratch capacity.
func WithConnSendBufCap(n int) ConnOption {
	return func(c *connConfig) { c.sendBufCap = n }
}

// WithConnReassemblyBufCap sets the fragmented-message accumulation capacity.
func WithConnReassemblyBufCap(n int) ConnOption {
	return func(c *connConfig) { c.reassemblyBufCap = n }
}

// NewWsConn creates a new WebSocket connection state.
func NewWsConn(streamID uint32, handler Handler, maxMsgSize int, recvBufCap int, opts ...ConnOption) *WsConn {
	cfg := connConfig{
		ctx:              context.Background(),
		role:             ServerRole,
		sendBufCap:       DefaultSendBufCap,
		reassemblyBufCap: maxMsgSize,
	}
	if cfg.reassemblyBufCap <= 0 {
		cfg.reassemblyBufCap = recvBufCap
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.ctx == nil {
		cfg.ctx = context.Background()
	}
	if recvBufCap < 0 {
		recvBufCap = 0
	}
	if cfg.sendBufCap < 0 {
		cfg.sendBufCap = 0
	}
	if cfg.reassemblyBufCap < 0 {
		cfg.reassemblyBufCap = 0
	}
	return &WsConn{
		StreamID: streamID,
		recv:     newRecvBuf(recvBufCap),
		msg:      NewMsgReassemblyBuffer(maxMsgSize, cfg.reassemblyBufCap),
		Phase:    WsPhaseOpen,
		handler:  handler,
		ctx:      cfg.ctx,
		role:     cfg.role,
		sendBuf:  make([]byte, cfg.sendBufCap),
	}
}

// Context returns the context used for application callbacks.
func (wc *WsConn) Context() context.Context {
	if wc.ctx == nil {
		return context.Background()
	}
	return wc.ctx
}

// SetContext sets the context used for subsequent application callbacks.
func (wc *WsConn) SetContext(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	wc.ctx = ctx
}

// SetWriteFunc sets the callback used to send frames to the peer.
func (wc *WsConn) SetWriteFunc(fn WriteFunc) {
	wc.writeFn = fn
}

// FeedData buffers data, then dispatches complete WebSocket frames.
// If data exceeds the available receive space, FeedData returns [ErrBufferFull]
// before accepting any of it. Errors during frame processing can follow
// delivery of earlier frames from the same call. If an automatic Pong write
// would block, the Ping and subsequent frames stay buffered. Call FeedData(nil)
// when the writer is ready to retry the reply and process those frames. Bytes
// after a valid peer Close return [ErrClosed], including bytes in the same batch.
func (wc *WsConn) FeedData(data []byte) error {
	if wc.Phase == WsPhaseClosed || wc.closeReceived && len(data) != 0 {
		wc.handleError(ErrClosed)
		return ErrClosed
	}
	if !wc.recv.write(data) {
		wc.handleError(ErrBufferFull)
		return ErrBufferFull
	}

	for !wc.closeReceived {
		buf := wc.recv.peek()
		if len(buf) < 2 {
			return nil
		}
		f, consumed, err := ParseFrame(buf)
		if err != nil {
			if err == iox.ErrWouldBlock {
				return nil
			}
			wc.handleError(err)
			return err
		}
		err = wc.dispatch(f)
		if err != nil && f.Opcode == OpPing && iox.IsWouldBlock(err) {
			// ParseFrame decoded this client Ping in place. Restore its wire
			// payload so the next parse sees the same frame.
			MaskPayload(f.Payload, f.MaskKey)
			return err
		}
		wc.recv.consume(consumed)
		if err != nil {
			return err
		}
	}
	if wc.recv.available() != 0 {
		wc.recv.reset()
		wc.handleError(ErrClosed)
		return ErrClosed
	}
	return nil
}

// SendMessage encodes and sends a complete data message to the peer.
// Server-to-client frames are never masked per RFC 6455 §5.1.
func (wc *WsConn) SendMessage(opcode uint8, payload []byte) error {
	if wc.writeFn == nil || wc.Phase != WsPhaseOpen {
		return ErrClosed
	}
	if wc.role != ServerRole {
		return ErrProtocolViolation
	}
	if opcode != OpText && opcode != OpBinary {
		return ErrProtocolViolation
	}
	if opcode == OpText && !utf8.Valid(payload) {
		return ErrProtocolViolation
	}
	sz := FrameSize(len(payload), false)
	buf, err := wc.sendScratch(sz)
	if err != nil {
		return err
	}
	EncodeFrame(buf, true, opcode, false, [4]byte{}, payload)
	return wc.writeFn(buf)
}

// SendClose sends a close frame with the given status code and reason.
// It is valid while open, or after a peer close when no local close was sent.
// A successful reply completes the handshake even after HandleClose returns.
func (wc *WsConn) SendClose(code uint16, reason []byte) error {
	if wc.writeFn == nil || wc.Phase == WsPhaseClosed || wc.closeSent {
		return ErrClosed
	}
	if wc.Phase != WsPhaseOpen && wc.Phase != WsPhaseClosing {
		return ErrClosed
	}
	if wc.role != ServerRole {
		return ErrProtocolViolation
	}
	payloadLen := 0
	if code == CloseNoStatus {
		if len(reason) != 0 {
			return ErrProtocolViolation
		}
	} else {
		if !isValidCloseCode(code) {
			return ErrProtocolViolation
		}
		if len(reason) > 123 {
			return ErrPayloadLimit
		}
		if !utf8.Valid(reason) {
			return ErrProtocolViolation
		}
		payloadLen = 2 + len(reason)
	}
	sz := FrameSize(payloadLen, false)
	buf, err := wc.sendScratch(sz)
	if err != nil {
		return err
	}
	payload := buf[2:sz]
	if payloadLen != 0 {
		binary.BigEndian.PutUint16(payload[:2], code)
		copy(payload[2:], reason)
	}
	EncodeFrame(buf, true, OpClose, false, [4]byte{}, payload)
	if err := wc.writeFn(buf); err != nil {
		return err
	}
	wc.closeSent = true
	if wc.closeReceived {
		wc.Phase = WsPhaseClosed
	} else {
		wc.Phase = WsPhaseClosing
	}
	return nil
}

// SendPong sends a pong frame echoing the given payload.
func (wc *WsConn) SendPong(payload []byte) error {
	if wc.writeFn == nil || wc.Phase == WsPhaseClosed || wc.closeReceived {
		return ErrClosed
	}
	if wc.role != ServerRole {
		return ErrProtocolViolation
	}
	if len(payload) > 125 {
		return ErrPayloadLimit
	}
	sz := FrameSize(len(payload), false)
	buf, err := wc.sendScratch(sz)
	if err != nil {
		return err
	}
	EncodeFrame(buf, true, OpPong, false, [4]byte{}, payload)
	return wc.writeFn(buf)
}

func (wc *WsConn) sendScratch(size int) ([]byte, error) {
	if size < 0 || size > len(wc.sendBuf) {
		return nil, ErrBufferFull
	}
	return wc.sendBuf[:size:size], nil
}

func (wc *WsConn) dispatch(f Frame) error {
	if err := wc.checkFrameRole(f); err != nil {
		wc.handleError(err)
		return err
	}
	if f.IsControl() {
		return wc.handleControl(f)
	}

	msg, ok, err := wc.msg.Feed(f)
	if err != nil {
		wc.handleError(err)
		return err
	}
	if ok && wc.handler != nil {
		wc.handler.HandleMessage(wc.Context(), wc, msg)
	}
	return nil
}

func (wc *WsConn) checkFrameRole(f Frame) error {
	switch wc.role {
	case ServerRole:
		if !f.Masked {
			return ErrProtocolViolation
		}
	case ClientRole:
		if f.Masked {
			return ErrProtocolViolation
		}
	default:
		return ErrProtocolViolation
	}
	return nil
}

func (wc *WsConn) handleControl(f Frame) error {
	switch f.Opcode {
	case OpClose:
		cp, err := ParseClosePayload(f.Payload)
		if err != nil {
			wc.handleError(err)
			return err
		}
		// RFC 6455 §7.1.3: if we already sent a close frame (Closing),
		// the peer's close completes the handshake. Otherwise notify the
		// handler which is responsible for sending the close response.
		previouslySent := wc.closeSent
		wc.closeReceived = true
		if !previouslySent {
			wc.Phase = WsPhaseClosing
		}
		if wc.handler != nil {
			code := cp.Code
			if len(f.Payload) == 0 {
				code = CloseNoStatus
			}
			wc.handler.HandleClose(wc.Context(), wc, code, cp.Reason)
		}
		if previouslySent || wc.closeSent {
			wc.Phase = WsPhaseClosed
		}
	case OpPing:
		// RFC 6455 §5.5.2: respond with pong echoing the payload.
		if err := wc.SendPong(f.Payload); err != nil {
			wc.handleError(err)
			return err
		}
	case OpPong:
		// No-op.
	}
	return nil
}

func (wc *WsConn) handleError(err error) {
	if wc.handler != nil {
		wc.handler.HandleError(wc.Context(), wc, err)
	}
}
