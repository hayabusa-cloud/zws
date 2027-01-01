// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex_test

import (
	"context"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zh2"
	h2urex "code.hybscloud.com/zh2/urex"
	"code.hybscloud.com/zws"
	wsurex "code.hybscloud.com/zws/urex"
)

func ExampleBinding_Middleware() {
	if err := serveEcho(context.Background(), "127.0.0.1:8080"); err != nil {
		panic(err)
	}
}

func serveEcho(ctx context.Context, addr string) error {
	echo := zws.Options{
		MaxMessage:    4096,
		AssemblyBytes: 4096,
		OnMessage: func(c *zws.Conn, m zws.Message) {
			if c.Phase() != zws.WsPhaseOpen {
				return
			}
			_, err := c.Send(m.Opcode, m.Payload)
			if iox.IsWouldBlock(err) {
				err = c.Close(zws.CloseTryAgainLater, nil, time.Time{})
			}
			if err != nil {
				c.Abort(err)
			}
		},
		OnComplete: func(t zws.Ticket) {
			if err := t.Return(); err != nil {
				panic(err)
			}
		},
	}
	ws, err := wsurex.New(wsurex.Options{
		Core: echo,
		Accept: func(_ zh2.StreamRef, headers []zh2.Header) (string, error) {
			path, origin := "", ""
			for _, h := range headers {
				switch h.Name {
				case ":path":
					path = h.Value
				case "origin":
					origin = h.Value
				}
			}
			if path != "/chat" || origin != "https://example.com" {
				return "", wsurex.ErrOpening
			}
			return "", nil
		},
	})
	if err != nil {
		return err
	}
	h2opts, err := ws.Wrap(zh2.Options{})
	if err != nil {
		return err
	}
	h2, err := h2urex.New(h2urex.Options{Core: h2opts})
	if err != nil {
		return err
	}
	cfg, err := h2.Configure(urex.DefaultRuntimeOptions())
	if err != nil {
		return err
	}
	cfg.Options = append(cfg.Options, func(o *uring.Options) { o.LockedBufferMem = 1 << 20 })
	handler := ws.Middleware(h2)(urex.NoopHandler{})
	return urex.ListenAndServe(ctx, "tcp4", addr, handler, cfg)
}
