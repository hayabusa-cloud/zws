// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package upgrade_test

import (
	"context"
	"time"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zws"
	"code.hybscloud.com/zws/upgrade"
)

func ExampleBinding_Middleware() {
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
	if err := serveUpgrade(context.Background(), "127.0.0.1:8081", echo); err != nil {
		panic(err)
	}
}

func serveUpgrade(ctx context.Context, addr string, echo zws.Options) error {
	ws, err := upgrade.New(upgrade.Options{
		Core: echo,
		Accept: func(_ urex.Endpoint, r upgrade.Request) (string, error) {
			if string(r.Host) != "example.com" || string(r.Target) != "/chat" ||
				string(r.Origin) != "https://example.com" {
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
	cfg.Options = append(cfg.Options, func(o *uring.Options) { o.LockedBufferMem = 1 << 20 })
	handler := ws.Middleware()(urex.NoopHandler{})
	return urex.ListenAndServe(ctx, "tcp4", addr, handler, cfg)
}
