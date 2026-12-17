// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws

import (
	"bytes"
	"math"
	"testing"
)

func TestSendScratchUnrepresentableFrame(t *testing.T) {
	var c WsConn
	if buf, err := c.sendScratch(FrameSize(math.MaxInt, false)); err != ErrBufferFull || buf != nil {
		t.Fatalf("sendScratch returned %v, %v", buf, err)
	}
}

func TestCommandStorage(t *testing.T) {
	for _, tc := range []struct {
		name             string
		maxMessage, send int
		clientReuse      bool
		want             int
	}{
		{"server message limit", 125, 16384, false, 127},
		{"server send limit", 65536, 126, false, 130},
		{"client reuse short", 125, 16384, true, 131},
		{"client reuse extended", 65536, 65536, true, 65550},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := Options{MaxMessage: tc.maxMessage, SendBytes: tc.send, Commands: 3}
			if tc.clientReuse {
				opts.Mask = func() ([4]byte, error) { return [4]byte{1, 2, 3, 4}, nil }
			}
			c, err := NewConn(ServerRole, opts)
			if err != nil {
				t.Fatal(err)
			}
			for i, cmd := range c.commands {
				if cap(cmd.data) != tc.want {
					t.Fatalf("slot %d has %d bytes, want %d", i, cap(cmd.data), tc.want)
				}
			}
			if tc.clientReuse {
				c.Abort(nil)
				if err := c.Reuse(ClientRole); err != nil {
					t.Fatal(err)
				}
			}
			p := bytes.Repeat([]byte("a"), min(tc.maxMessage, tc.send))
			ticket, err := c.Send(OpBinary, p)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.NextOutput()
			if err != nil {
				t.Fatal(err)
			}
			frame, n, err := ParseFrame(bytes.Clone(out.Bytes()))
			if err != nil || n != tc.want || frame.Masked != tc.clientReuse || !bytes.Equal(frame.Payload, p) {
				t.Fatalf("decoded %d bytes, masked=%t, payload length=%d, err %v", n, frame.Masked, len(frame.Payload), err)
			}
			if err := out.Advance(n, nil); err != nil {
				t.Fatal(err)
			}
			if err := ticket.Return(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
