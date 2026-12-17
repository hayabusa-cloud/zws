// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

// recvBuf is a sliding-window receive buffer for per-stream WebSocket
// frame accumulation. It provides zero-copy peek access and compacts
// automatically when consumed data exceeds half the buffer.
type recvBuf struct {
	buf  []byte
	rpos int
	wpos int
}

func newRecvBuf(capacity int) recvBuf {
	return recvBuf{buf: make([]byte, capacity)}
}

// write appends the whole batch or leaves the buffer untouched.
func (b *recvBuf) write(data []byte) bool {
	if len(data) > b.free() {
		if len(data) > len(b.buf)-b.available() {
			return false
		}
		b.compact()
	}
	b.wpos += copy(b.buf[b.wpos:], data)
	return true
}

func (b *recvBuf) peek() []byte {
	return b.buf[b.rpos:b.wpos]
}

func (b *recvBuf) consume(n int) {
	b.rpos += n
	if b.rpos >= b.wpos {
		b.rpos = 0
		b.wpos = 0
	} else if b.rpos > len(b.buf)/2 {
		b.compact()
	}
}

func (b *recvBuf) compact() {
	if b.rpos == 0 {
		return
	}
	n := copy(b.buf, b.buf[b.rpos:b.wpos])
	b.rpos = 0
	b.wpos = n
}

func (b *recvBuf) available() int {
	return b.wpos - b.rpos
}

func (b *recvBuf) free() int {
	return len(b.buf) - b.wpos
}

func (b *recvBuf) reset() {
	b.rpos = 0
	b.wpos = 0
}
