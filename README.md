# zws

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zws.svg)](https://pkg.go.dev/code.hybscloud.com/zws)
[![CI](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zws/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zws)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zws` lets Go services built on [urex](https://code.hybscloud.com/urex) use the same WebSocket message handler for HTTP/2 Extended CONNECT and HTTP/1.1 Upgrade. Each session stays on the event loop that opened it.

On HTTP/2, [zh2](https://code.hybscloud.com/zh2) multiplexes streams and manages flow control. Each WebSocket uses one stream. For example, a chat client can receive live messages over WebSocket while fetching chat history over another stream on the same TCP connection.

After an HTTP/1.1 Upgrade, the entire TCP connection carries WebSocket traffic. To serve both protocols, run a listener for each, with its own `urex` runtime and `io_uring` event loop.

| Package | Role | Go example |
|---|---|---|
| [`code.hybscloud.com/zws/urex`](urex) | Opens and accepts HTTP/2 tunnels with Extended CONNECT ([RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html#section-5)). | [Echo server](urex/example_test.go) |
| [`code.hybscloud.com/zws/upgrade`](upgrade) | Accepts only WebSocket Upgrade requests on a dedicated HTTP/1.1 listener ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.2)). | [Upgrade server](upgrade/example_test.go) |
| [`code.hybscloud.com/zws`](agents/implementation.md#portable-core) | Implements RFC 6455 over an ordered byte stream with bounded storage. | [Frame I/O](engine_example_test.go) |

Neither binding supports HTTP/3 or WebSocket extensions such as compression.

## Getting started

To install both bindings, run this command in your Go module.

```sh
go get code.hybscloud.com/zws/urex code.hybscloud.com/zws/upgrade
```

You can try the portable core without starting a server. With Go 1.27 or later and the dependencies in [go.mod](go.mod), run the [partial write example](engine_example_test.go) from the repository root.

```sh
go test -timeout 120s -count=1 -v -run '^ExampleConn_Send$' .
```

The test prints `PASS` if a write interrupted after the frame header and the first two bytes of `hello` resumes at `llo`.

Both [native bindings](agents/implementation.md#linux-binding) require Linux 6.18 or later with `io_uring` enabled. CI uses the [Go compiler with atomix intrinsics](.github/setup-go.sh).

### Run a local echo server

From the repository root, start the [HTTP/1.1 echo server](examples/echo/main_linux.go). It listens only on loopback and accepts requests for `/chat` without an `Origin` header.

```sh
go run ./examples/echo
```

When the server prints `Listening on ws://127.0.0.1:8081/chat`, run this client in a second terminal with Node.js 24.

```sh
node -e '
const ws = new WebSocket("ws://127.0.0.1:8081/chat")
const timer = setTimeout(() => { throw new Error("Echo timed out") }, 5000)
let echoed = false
ws.onopen = () => ws.send("hello")
ws.onmessage = ({ data }) => {
  if (data !== "hello") throw new Error("Unexpected echo")
  echoed = true
  console.log(data)
  ws.close(1000)
}
ws.onclose = ({ code, wasClean }) => {
  clearTimeout(timer)
  console.log("Close", code)
  if (!echoed || code !== 1000 || !wasClean) process.exitCode = 1
}
'
```

The client prints `hello` and `Close 1000`. It exits successfully only if it receives the expected echo and closes cleanly within five seconds. Press Ctrl+C in the server terminal to free port 8081.

To check the exchange with Go alone, run `go test -timeout 120s -count=1 -v -run '^TestEcho$' ./examples/echo`. The test starts its own server on a free port and prints `PASS` on success.

## Serve an echo endpoint over HTTP/2

For `wss://`, terminate TLS at a reverse proxy. In the examples below, the proxy connects directly to port 8080 using cleartext HTTP/2 with prior knowledge and forwards HTTP/1.1 Upgrade requests to port 8081.

This echo server accepts requests for `/chat` with the Origin header set to `https://example.com`. The `echo` handler sends back each complete text or binary message up to 4 KiB. If the send queue is full when it tries to reply, it starts the closing handshake on that stream with code 1013.

The [complete example](urex/example_test.go) imports `code.hybscloud.com/zh2/urex` as `h2urex` and `code.hybscloud.com/zws/urex` as `wsurex`. The next two blocks form the body of `func serveEcho(ctx context.Context, addr string) error`.

```go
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
```

Use `Accept` to check the path, Origin and any credentials your service requires. Return an empty string to proceed without a subprotocol, or select one of the names the client offered, up to 1,024 bytes. If you omit this callback, the server rejects all WebSocket opening requests.

Create the HTTP/2 binding with the options returned by `ws.Wrap`. Mount `ws.Middleware(h2)` once. It includes the HTTP/2 handler and forwards ordinary requests to your existing HTTP callbacks. This example reserves 1 MiB for registered buffers.

```go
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
```

Start the listener with `serveEcho(ctx, "127.0.0.1:8080")`. The call to `urex.ListenAndServe` runs the event loop.

The server starts `OpenTimeout` when the HTTP/2 response first blocks. It keeps the `Accept` decision and checks the original deadline before each retry and before calling `OnOpen`.

## Accept an HTTP/1.1 Upgrade

A browser can request a WebSocket before it has an HTTP/2 connection. The [Upgrade example](upgrade/example_test.go) serves the same echo endpoint on a second port. Define `echo` in the caller using the same options as above and pass it to the listener.

Import `code.hybscloud.com/zws/upgrade` and use this block as the body of `func serveUpgrade(ctx context.Context, addr string, echo zws.Options) error`.

```go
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
```

Start the second listener with `serveUpgrade(ctx, "127.0.0.1:8081", echo)`. Have the proxy preserve `Host: example.com` when forwarding to the loopback address. The handler checks the host, request target and Origin.

The server calls `Accept` at most once per valid request. It skips the call if the opening deadline has passed. Request fields are read-only and valid only during the call.

If the write would block, the server keeps the prepared response. Before each retry, it rechecks transport permission and the original deadline.

## Open an HTTP/2 tunnel to another service

The HTTP/2 binding can also act as a WebSocket client. Supply a nonblocking `Core.Mask` function that returns a fresh, unpredictable masking key for each frame. If it returns `iox.ErrWouldBlock`, the provider must wake the event loop when a key becomes available.

To connect to the echo server on port 8080, send an Extended CONNECT request with these headers.

```go
headers := []zh2.Header{
	{Name: ":method", Value: "CONNECT"},
	{Name: ":protocol", Value: "websocket"},
	{Name: ":scheme", Value: "http"},
	{Name: ":authority", Value: "127.0.0.1:8080"},
	{Name: ":path", Value: "/chat"},
	{Name: "sec-websocket-version", Value: "13"},
	{Name: "origin", Value: "https://example.com"},
}
```

If you offer subprotocols, the client checks the combined length of the `sec-websocket-protocol` values before reserving a session slot. The 1,024-byte limit includes one comma between fields. Larger offers return `wsurex.ErrOpening` even when all slots are busy.

### Request a tunnel

Set `zh2.Options.OnReady` before calling `ws.Wrap`. To request the tunnel as soon as the connection is ready, call `ws.Open(conn, headers)` inside that callback. The borrowed connection is valid only until the callback returns.

To defer the request or allow a retry, capture `endpoint, ok := h2.Endpoint(conn)` before returning. If `ok` is true, save the endpoint for a later call to `ws.OpenEndpoint(endpoint, headers)` on the same event loop.

- A `nil` error means CONNECT is queued. The mounted client starts `OpenTimeout` and waits for a response. `OnOpenError` reports any subsequent opening failure, including `zws.ErrDeadline` on timeout.
- On `iox.ErrWouldBlock`, keep the endpoint and headers. When the event loop wakes, recheck permission and your application deadline before retrying outside the callback.
- If `zh2.Options.Check` returns `iox.ErrMore`, keep the request and [retry it explicitly](agents/architecture.md#opening-a-tunnel) when the guard allows it.

If all session slots were busy, the next slot release triggers `Core.Wake` when configured. A single wake can cover several requests and reserves no slot. HTTP/2 and application policy changes need their own wake signals.

## Working with an open session

Register `OnOpen` to receive the `Session` and send the first message. The callback runs at a different point for each role.

| Role | When the binding calls `OnOpen` |
|---|---|
| HTTP/2 server | `zh2` has queued the `200` response headers. |
| HTTP/2 client | The binding has validated the server’s successful response. |
| HTTP/1.1 server | The transport has written the `101` response and released its buffer. |

Keep the session handle for later commands on the same event loop. Borrow the core through `Session.Core()` only when you need it. Once the session ends, commands on the old handle return `zws.ErrStale` even if another session reuses the core.

`Session.Subprotocol()` returns the selected name as read-only bytes. Copy it to keep it beyond the session. The method returns `nil` if no subprotocol was selected or the session has ended.

### Send a message

The echo handler can pass `m.Payload` directly to `Send` because a successful call copies the bytes before returning. If you need the payload later, including for a retry, make your own copy before `OnMessage` returns.

A successful `Session.Send` or `Ping` queues one command and returns a ticket for the local write. If the call returns an error, nothing was queued.

| Call result | Next step |
|---|---|
| `nil` error | `Result.Released` is already true. You can reuse your own buffer. Sending again would duplicate the command. |
| `iox.ErrWouldBlock` | Keep the payload and retry when the cause clears. If the queue is full, [returning a completed ticket](engine_example_test.go) frees a slot. |
| `iox.ErrMore` | Follow the retry policy of the callback that returned the signal. |
| `zws.ErrClosed` | Stop retrying on this session. During the closing handshake, `Session.Valid()` can still be true. |
| Any other error | Handle the error before deciding whether to retry. |

### Track the local write

Call `Ticket.Observe` to check progress. `Result.Written` counts payload bytes. `Result.WireWritten` also counts the WebSocket header and any masking key. Both counts include progress reported alongside an error.

Once `Result.Done` is true, check `Result.Err` and call `Ticket.Return` exactly once, even after cancellation. Returning the ticket frees the command slot and invalidates every copy. The echo server does this in `OnComplete`.

If the transport still holds a frame, `OnComplete` can run after `OnClose`. In [ExampleTicket_Observe](engine_example_test.go), the connection times out before the transport reports a write error. The ticket records that error and four bytes of progress, including two bytes of payload.

### Match a reply to a request

A client can receive a reply before it gets confirmation of the local write. The [edit example](urex/example_session_test.go) sends two edits over one WebSocket. Each follows a `sess` protocol that pairs a request with its reply. The server returns revision 10 for request 17 and revision 15 for request 18.

`takt.Step` runs each exchange up to the send. Before each attempt, the client uses `cove` to check that it can start a new exchange and has permission to send. If the queue is full, it keeps the same `kont` suspension, payload and deadline. Once `Send` succeeds, the client records the ticket and request ID, then resumes the suspension exactly once.

`tempo.Both` tracks the local write and the matching reply independently. This client has one command slot. Before sending the second edit, it must return the first ticket and process the reply.

In one [timing test](urex/session_turn_test.go), the client stops waiting at tick 10 but can still match a reply by request ID before the cutoff at tick 20. The reply arrives at tick 12, allowing the next edit to proceed. The first request still reports a timeout.

## Close a session

Call `Session.Close` while the event loop is running. If you [drive the runtime directly](agents/architecture.md#service-and-retirement), keep calling `Poll` during the closing handshake. A clean close requires both peers to exchange Close frames and end the stream in both directions. Return every completed ticket so the binding can reuse the session slot.

`OpenTimeout` and `CloseTimeout` each default to five seconds. A close timeout resets one HTTP/2 stream or closes the entire upgraded HTTP/1.1 connection.

Canceling the server context starts runtime shutdown. If `urex.ListenAndServe` returns a `*urex.ShutdownError`, use the runtime in that error to retry `Runtime.Shutdown` from the same goroutine.

## Drive the portable core

Both Linux bindings drive `Conn` for you. With a custom transport, complete the handshake before passing bytes to the core. Serialize calls on the connection, its output and its tickets.

### Read a message

In the [read example](engine_example_test.go), the first read ends halfway through the masking key. `Input` leaves the source bytes unchanged and tracks the mask position across reads. The position resets to zero for each frame. The second read completes the message and the example prints `hi`.

```go
c, err := zws.NewConn(zws.ServerRole, zws.Options{
	AssemblyBytes: 4096,
	OnMessage: func(_ *zws.Conn, m zws.Message) {
		fmt.Println(string(m.Payload))
	},
})
if err != nil {
	panic(err)
}
for _, input := range [][]byte{
	{0x81, 0x82, 1, 2},
	{3, 4, 'h' ^ 1, 'i' ^ 2},
} {
	for len(input) > 0 {
		n, err := c.Input(input, 1)
		input = input[n:]
		if err == iox.ErrWouldBlock {
			break
		}
		if err != nil && err != iox.ErrMore {
			panic(err)
		}
	}
}
```

Use the byte count from `Input` to skip the consumed prefix before handling the error. On `iox.ErrMore`, pass the remaining bytes back to the core. On `iox.ErrWouldBlock`, wait for more input. Call `InputEnd` after the transport reports EOF and the core has consumed the last bytes.

With a positive `AssemblyBytes` limit, `OnMessage` receives complete, validated messages. At zero, `OnChunk` delivers data as it arrives. A later chunk can still fail validation, so wait for `End` before treating the message as complete. In both modes, the data is valid only during the callback.

### Resume a partial write

After `Send`, call `NextOutput`. When the transport takes the output, call `Accept`. Once the transport releases the bytes, pass the wire byte count for that attempt and any error to `Advance`.

In [`ExampleConn_Send`](engine_example_test.go), the transport writes the two-byte header and `he` from `hello` before blocking. The ticket records four wire bytes, two of them payload. When the transport is writable again, `Output.Bytes()` on the same output returns just `llo`.

With `Advance`, both `iox.ErrWouldBlock` and `iox.ErrMore` keep the output active even after the last byte. If the transport gives you a completed write receipt, use `Settle(n, err)` instead. It treats every non-nil error as final.

After sending Close, allow Pong frames until the peer sends Close. When `Output.End()` is true, end the local side of the stream even if the output is empty. For empty output, call `Advance(0, nil)` once the transport confirms EOF.

## Further reading

[Specification](spec/README.md) · [Caller guide](agents/INDEX.md) · [Verification](agents/verification.md) · [Benchmarks](BENCHMARKS.md)

## License

MIT. ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com).
