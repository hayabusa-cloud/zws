// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package main_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"code.hybscloud.com/zws"
	echo "code.hybscloud.com/zws/examples/echo"
)

func TestFullQueue(t *testing.T) {
	opts := echo.EchoOptions()
	opts.Commands = 1
	c, err := zws.NewConn(zws.ServerRole, opts)
	if err != nil {
		t.Fatal(err)
	}
	// The first echo occupies the only slot. The second message starts
	// Close before any write. Neither the third message nor the peer's
	// Close 1000 may replace the local Close 1013.
	wire := []byte{
		0x81, 0x81, 1, 2, 3, 4, 'a' ^ 1,
		0x81, 0x81, 5, 6, 7, 8, 'b' ^ 5,
		0x81, 0x81, 9, 10, 11, 12, 'c' ^ 9,
		0x88, 0x82, 13, 14, 15, 16, 0x03 ^ 13, 0xe8 ^ 14,
	}
	if n, err := c.Input(wire, 32); n != len(wire) || err != nil {
		t.Fatalf("input = %d, %v", n, err)
	}
	out, err := c.NextOutput()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), []byte{0x88, 2, 0x03, 0xf5}) {
		t.Fatalf("expected Close 1013, got %x", out.Bytes())
	}
	if err := out.Advance(len(out.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	c.InputEnd()
	if !c.Retired() || c.Err() != nil {
		t.Fatalf("after close and canceled ticket return: retired = %t, err = %v", c.Retired(), c.Err())
	}
}

func TestEcho(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ready := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- echo.Serve(ctx, "127.0.0.1:0", func(host string) { ready <- host })
	}()

	var addr string
	select {
	case addr = <-ready:
	case err := <-done:
		t.Fatalf("listener stopped before startup: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer func() {
		cancel()
		if err := <-done; err != context.Canceled {
			t.Errorf("shutdown = %v", err)
		}
	}()

	open := func(t *testing.T, host, target, origin, status string) net.Conn {
		t.Helper()
		c, err := net.DialTimeout("tcp4", addr, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		if err := c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
		}
		_, err = fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: %s\r\n%s"+
			"Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"+
			"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n", target, host, origin)
		if err != nil {
			t.Fatal(err)
		}
		read(t, c, []byte(status))
		return c
	}
	const accepted = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n"
	const denied = "HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
	t.Run("policy", func(t *testing.T) {
		open(t, "example.com", "/chat", "", denied)
		open(t, "127.0.0.1", "/chat", "", denied)
		open(t, addr, "/other", "", denied)
		open(t, addr, "/chat", "Origin: http://example.com\r\n", denied)
	})
	t.Run("messages", func(t *testing.T) {
		c := open(t, addr, "/chat", "", accepted)
		// Exceed the default eight slots to exercise ticket return.
		for range 9 {
			exchange(t, c, zws.OpText, []byte("hello"))
		}
		exchange(t, c, zws.OpBinary, bytes.Repeat([]byte{0, 255}, 2048))
		exchange(t, c, zws.OpClose, []byte{3, 232}) // 1000, normal closure
	})
	t.Run("oversize", func(t *testing.T) {
		c := open(t, addr, "/chat", "", accepted)
		send(t, c, zws.OpBinary, make([]byte, 4097))
		var b [1]byte
		if n, err := c.Read(b[:]); n != 0 || err != io.EOF && !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("expected disconnect without an echo, got %d bytes, %v", n, err)
		}
	})
}

func send(t *testing.T, c net.Conn, op byte, data []byte) {
	t.Helper()
	var mask [4]byte
	rand.Read(mask[:])
	request := make([]byte, zws.FrameSize(len(data), true))
	zws.EncodeFrame(request, true, op, true, mask, data)
	if _, err := c.Write(request); err != nil {
		t.Fatal(err)
	}
}

func exchange(t *testing.T, c net.Conn, op byte, data []byte) {
	t.Helper()
	send(t, c, op, data)
	reply := make([]byte, zws.FrameSize(len(data), false))
	zws.EncodeFrame(reply, true, op, false, [4]byte{}, data)
	read(t, c, reply)
}

func read(t *testing.T, c net.Conn, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	if n, err := io.ReadFull(c, got); err != nil {
		t.Fatalf("read %d/%d bytes: %v, got %.64q", n, len(want), err, got[:n])
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("unexpected reply of %d bytes: %.64q", len(got), got)
	}
}
