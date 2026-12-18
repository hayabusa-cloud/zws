# Implementation and migration

The Go module lives at the repository root. The portable package implements WebSocket framing and connection state. The Linux bindings support HTTP/2 tunnels and dedicated HTTP/1.1 Upgrade connections. [Package documentation](../doc.go)

## Portable core

| Responsibility | Source |
|---|---|
| Provision a connection, select its role, close it and reuse its storage | [engine.go](../engine.go), [role.go](../role.go) |
| Read immutable input, validate UTF-8, deliver chunks or assemble a complete message | [engine_input.go](../engine_input.go) |
| Admit Send and Ping, order control frames, expose immutable output and apply write feedback | [engine_output.go](../engine_output.go) |
| Track an accepted send, report its byte counts and reclaim its slot when the caller returns the ticket | [engine_ticket.go](../engine_ticket.go) |
| Work with frame headers, masks, close payloads, opcodes and protocol errors | [frame.go](../frame.go), [mask.go](../mask.go), [close.go](../close.go), [const.go](../const.go), [error.go](../error.go) |
| Use the synchronous adapter, its handlers, message reassembly and receive buffer | [conn.go](../conn.go), [handler.go](../handler.go), [message.go](../message.go), [recvbuf.go](../recvbuf.go), [defaults.go](../defaults.go) |

Application frames wait in admission order. Each occupied command slot can link to the next waiting frame. Exposing a frame removes it from that queue. The output cursor then owns its progress through partial writes, and the slot remains occupied until the caller returns the completed ticket. A newly admitted frame goes to the back even when it reuses a lower slot. See the [queue tests](../engine_order_test.go).

Within one connection generation, successful admissions minus successful ticket returns equals the number of occupied slots. `Retired` compares those totals in constant time and separately checks close notification and output release. `Reuse` resets both totals together.

### Synchronous adapter

Use [`WsConn`](../conn.go) when the writer can consume or copy a complete frame before `WriteFunc` returns. The writer may return `iox.ErrWouldBlock` only if it accepted no bytes. If an automatic Pong would block, call `FeedData(nil)` when the writer is ready. The adapter keeps the Ping and any following frames buffered.

In client mode, `WsConn` can only receive. Use [`Conn`](../engine.go) for incremental input and output in either role.

If a batch exceeds the space left in the receive buffer, `WsConn.FeedData` returns `ErrBufferFull` before accepting any of it. The buffered prefix stays intact. If each frame fits, split the batch at a frame boundary and retry. Once parsing starts, reassembly or the writer can also return `ErrBufferFull` after earlier messages have been delivered. Replaying the whole batch could deliver them twice.

## Linux binding

For HTTP/2, attach `zws/urex` to the existing HTTP/2 owner.

| Responsibility | Source |
|---|---|
| Assemble middleware, connect HTTP/2 callbacks, forward ordinary HTTP streams and handle parent closure | [urex/binding.go](../urex/binding.go) |
| Open a client tunnel, validate opening fields, select a subprotocol and publish a session on either role | [urex/opening.go](../urex/opening.go) |
| Match sessions to stream generations, reuse session slots and revoke failed sessions | [urex/session.go](../urex/session.go) |
| Service buffered input, opening and close deadlines, output tickets and retirement | [urex/driver.go](../urex/driver.go) |

A slot is free, waiting for a client response, waiting to admit the server response, or published. The server retries the stored response without calling `Accept` again. A published slot keeps its identity through cleanup. Return the opening ticket on completion. For DATA, wait for both completion and release, apply the reported byte count once, then return the ticket. Reuse requires both returns and a retired core.

The driver keeps one slot index per session in a fixed buffer when two or more sessions are configured. Each turn starts with the refused offers from the previous turn, then adds the other occupied slots. Compact the next set of refusals in place, preserving their order. A successful command leaves the queue even if its callback has more work.

The manual driver collects parent tickets in slot order and visits sessions in offer order. A cursor tracks ticket checks. A visit mark tracks each session's turn to send. Request another turn when a ticket completes after its check or a callback wakes a session that has already had its turn. A successful response retry uses that turn, so set the mark before calling `OnOpen`.

Check the core phase before requesting output. A live client can receive `ErrClosed` from its mask provider while preparing an automatic Pong or Close. Forward that failure to the session. For `ErrWouldBlock`, keep the control pending. When entropy returns, call `Binding.Wake` on the mounted owner or schedule [a manual step](architecture.md#manual-service).

## Direct server

| Responsibility | Source |
|---|---|
| Configure the native wire provider, reserve connection slots and revoke access at disconnect | [upgrade/binding.go](../upgrade/binding.go) |
| Validate the request, prepare the handshake and retain the selected subprotocol | [opening.go](../upgrade/internal/handshake/opening.go), [syntax.go](../upgrade/internal/handshake/syntax.go) |
| Check token and extension syntax in both native adapters | [internal/offer](../internal/offer/syntax.go) |
| Drive the opening, WebSocket frames, half-close and resource returns | [upgrade/driver.go](../upgrade/driver.go) |
| Bind commands and borrows to the original endpoint | [upgrade/session.go](../upgrade/session.go) |

## Migration

If you used `zws.Server.Middleware` during development, follow the [HTTP/2 server example](../urex/example_test.go). It imports `code.hybscloud.com/zws/urex` as `wsurex` and `code.hybscloud.com/zh2/urex` as `h2urex`.

Create `ws` with `wsurex.New`, supplying your callbacks and capacity limits in `wsurex.Options`. Call `ws.Wrap` before constructing the HTTP/2 binding and pass the wrapped options in the `Core` field of `h2urex.Options`. [Mount `ws.Middleware(h2)` once](architecture.md#http2-extended-connect). It already includes the HTTP/2 middleware.

## Dependencies and fixtures

Portable callers can import `code.hybscloud.com/zws` independently. `zws/urex` imports `zh2` and `urex` directly. The `zws/upgrade` import graph excludes `zh2`. A standalone build needs the adapter dependencies to resolve through the consumer’s module proxy. Local checkouts can supply these dependencies during development. [Module manifest](../go.mod)

The [Go tests](../vectors_test.go) embed the [frame vectors](../spec/vectors/frames.json). Each valid frame must decode to the expected fields and encode to the exact original bytes. Each error case must produce the documented outcome.
