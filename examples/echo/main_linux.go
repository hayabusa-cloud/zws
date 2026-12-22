// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

// Command echo serves WebSocket messages from a local command-line client.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"code.hybscloud.com/iofd"
	"code.hybscloud.com/iox"
	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/upgrade"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	err := serve(ctx, "127.0.0.1:8081", func(host string) {
		fmt.Println("Listening on ws://" + host + "/chat")
	})
	if err != nil && err != context.Canceled {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, addr string, ready func(string)) error {
	var host string
	ws, err := upgrade.New(upgrade.Options{
		Core: echoOptions(),
		Accept: func(_ urex.Endpoint, r upgrade.Request) (string, error) {
			// This loopback demo accepts clients that omit Origin.
			if string(r.Host) != host || string(r.Target) != "/chat" || r.Origin != nil {
				return "", upgrade.ErrOpening
			}
			return "", nil
		},
	})
	if err != nil {
		return err
	}
	cfg, err := ws.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		return err
	}
	// Reserve 1 MiB for this loopback listener's registered buffers.
	cfg.Options = append(cfg.Options, func(o *uring.Options) { o.LockedBufferMem = 1 << 20 })

	// Use the bound address for both the advertised URL and the Host check.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var listenErr error
	var events urex.ServeMux
	events.OnListen(func(_ context.Context, l urex.Listener) {
		fd := iofd.NewFD(l.Fd())
		sa, err := sock.GetSockname(&fd)
		if err != nil {
			listenErr = err
			cancel()
			return
		}
		host = sock.SockaddrToTCPAddr(sa).String()
		ready(host)
	})
	err = urex.ListenAndServe(ctx, "tcp4", addr, ws.Middleware()(&events), cfg)
	if err == context.Canceled && listenErr != nil {
		return listenErr
	}
	return err
}

// Both WebSocket bindings can use the same message and ticket callbacks.
func echoOptions() zws.Options {
	return zws.Options{
		MaxMessage:    4096,
		AssemblyBytes: 4096,
		OnMessage: func(c *zws.Conn, m zws.Message) {
			if c.Phase() != zws.WsPhaseOpen {
				return
			}
			// Send copies the borrowed payload on success. If the queue is
			// full, close with 1013 instead of retaining the message for retry.
			_, err := c.Send(m.Opcode, m.Payload)
			if iox.IsWouldBlock(err) {
				err = c.Close(zws.CloseTryAgainLater, nil, time.Time{})
			}
			if err != nil {
				c.Abort(err)
			}
		},
		OnComplete: func(t zws.Ticket) {
			// A canceled send also occupies a slot until its ticket is returned.
			if err := t.Return(); err != nil {
				panic(err)
			}
		},
	}
}
