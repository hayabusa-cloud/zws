# Architecture

[HTTP/2 Extended CONNECT](#http2-extended-connect) uses one stream. [HTTP/1.1 Upgrade](#http11-upgrade) takes over the TCP connection. Give each listener its own `urex` runtime. Share handler code and `zws.Options` across listeners, keeping mutable session state on its original event loop.

## Service and retirement

Choose [streaming or assembly](constraints.md#receive-messages) before startup. Authorize the [opening](protocol.md#opening) in `Accept`. Wait for `OnOpen` to get the session. An authorized opening can still fail with `OnOpenError`.

| What you have | How long to keep it |
|---|---|
| A message, chunk, Pong or Close reason | Copy any bytes you need after the callback. |
| `Session.Subprotocol()` | Borrow the name while the session is live. Copy it in `OnOpen` if cleanup needs it. A stale handle or no selection gives `nil`. |
| A core pointer in a callback | Use `binding.Session(c)` and check its boolean result. Keep the session for later calls. A reused core can represent a different peer. |
| A saved session | A closing session can still report `Valid()` while refusing sends with `zws.ErrClosed`. Stale handles return `zws.ErrStale`, even before `OnClose`. |
| A send ticket | Keep it until the local write finishes, even if the session is already stale. |

To abort a sibling on the same owner, borrow its core with `Session.Core()` and call `Abort(cause)` if the result is non-nil. Borrow again on each turn.

### Send tickets

A data message must fit both `MaxMessage` and `SendBytes`. Each accepted send or Ping occupies one of the core’s `Commands` slots until its ticket is returned.

| Observation | Next action |
|---|---|
| `Send` or `Ping` returns an error | Nothing was queued. On `iox.ErrWouldBlock`, retain the payload and retry when capacity, permission or entropy returns. Copy borrowed bytes before leaving the callback. |
| The call succeeds | Reuse the source immediately. The core copied it and `Result.Released` is true. Resending would duplicate the command. |
| `OnComplete` runs or `Ticket.Observe()` reports `Done` | Read `Written` for payload bytes, `WireWritten` for the total including framing, and `Err` for the local result. Return the ticket exactly once, including on failure. |
| `OnClose` runs | Record the connection cause. Keep collecting outstanding tickets. The last write can finish later with a different error. |

Choose one place to call `Ticket.Return()`. It returns `iox.ErrWouldBlock` while the write is pending. Success frees the slot, wakes the binding and invalidates all ticket copies. Allow another driver turn for session reuse. [Write after closure](../engine_example_test.go) · [Split writes](../upgrade/ownership_test.go)

### Closing a session

Start `Session.Close` before stopping the runtime. Keep polling through the [handshake and both stream ends](protocol.md#closing). The first nonzero deadline wins. If none is set, the driver starts `CloseTimeout` when it first sees the closing session, including a close requested inside a callback. Both native bindings default to five seconds for opening and five seconds for closing.

Runtime shutdown forces cleanup. The binding invalidates handles before cleanup callbacks run. Return outstanding tickets as they complete.

## HTTP/1.1 Upgrade

Follow the [dedicated server example](../upgrade/example_test.go). Call `upgrade.New`, use the runtime options returned by `ws.Configure` and mount `ws.Middleware()(handler)` once. The listener handles only inbound WebSocket openings. The default header budget is 16 KiB.

- Inspect `Request.Host`, `Target` (including the raw query), `Origin` and any credentials in `Accept`. Use `Request.Offers` to check a subprotocol. If the response blocks, the driver keeps the decision and rechecks transport permission and the deadline on retry.
- The opening timer starts when the binding receives the endpoint. The driver waits for the 101 write and buffer release and checks the deadline again. Even if the peer received 101, a late result gives `zws.ErrDeadline` through `OnOpenError`. Early EOF while 101 is pending gives `zws.ErrAbnormal`.
- For custom policy, supply both `Policy` and its `Check` method. Match resident capacity to `Sessions` and budget for both an input loan and an output record. After returning application-held credit, call `ws.Wake()` on the owner. [Shared capacity tests](../upgrade/scheduling_test.go)

### Disconnect and reconnect

An ordinary disconnect invalidates only the original endpoint. Losing input capacity can also invalidate an open session immediately. The driver reports `zws.ErrBufferFull` if it cannot retain already delivered input because the loan would block.

Transport capacity and session slots can return at different times. If the runtime refuses a connection, the binding never sees it. If the runtime admits it while every session slot is busy, `OnOpenError` reports `zws.ErrClosed` for that endpoint. [Reconnect and ownership tests](../upgrade/ownership_test.go)

## HTTP/2 Extended CONNECT

One `zh2/urex` owner parses the connection and controls flow for all DATA, including WebSocket controls. Other HTTP streams still reach their original callbacks.

1. Create `ws` with `wsurex.New`. Supply `Accept` for inbound requests and a [mask provider](constraints.md#callbacks) for outbound tunnels.
2. Set your HTTP callbacks before calling `ws.Wrap(h2Options)`. Pass the returned options as `h2urex.Options.Core` to `h2urex.New`.
3. Use the runtime options returned by `h2.Configure`. Mount `ws.Middleware(h2)(handler)` once. It includes the HTTP/2 middleware. See the [server example](../urex/example_test.go).

### Opening a tunnel

For an outbound tunnel, prepare the [CONNECT headers](../README.md#open-an-http2-tunnel-to-another-service). In `OnReady`, call `ws.Open(conn, headers)`. For a deferred attempt or retry, capture `endpoint, ok := h2.Endpoint(conn)` during that callback. If `ok`, use `ws.OpenEndpoint(endpoint, headers)` later on the same owner.

| Opening result | Next action |
|---|---|
| `nil` error | Keep the returned stream to identify any `OnOpenError`. Wait for `OnOpen` to send messages. |
| `iox.ErrWouldBlock` | Retain the endpoint and headers. Arrange a [wake](#capacity-and-scheduling), then recheck the endpoint, permission and deadline before retrying. |
| `zws.ErrStale` | Drop the saved endpoint. It has no current attachment to this parent. |
| `zh2.ErrDraining` or `zh2.ErrClosed` | Stop opening streams on this connection. |

On a mounted client, `OpenTimeout` starts at CONNECT admission. On a mounted server, it starts when response admission first blocks. The server retains the selection across retries and calls `Accept` only once. A retry that reaches the deadline yields `zws.ErrDeadline`. A refused opening resets its stream and reports `OnOpenError`, even when every slot is busy.

### Capacity and scheduling

If an outbound opening finds every slot busy, the next slot release calls `Core.Wake` if configured. A wake can cover several attempts and reserves no slot. Route the parent’s `Wake` and policy changes to the same [application driver](../urex/session_native_test.go). Retry outside wake callbacks.

`InputBytes` bounds unread DATA retained per session across parser turns. Overflow resets that stream. The binding consumes the queued suffix before applying `END_STREAM`. If the session is still open without a peer Close, new commands immediately return `zws.ErrStale`. The driver collects completed writes before reporting `zws.ErrAbnormal`.

A blocked DATA write stays with the binding. It waits for credit or command capacity and continues the same frame. A terminal refusal leaves the earlier byte counts and the write error on the ticket. Queued frames that never reached the writer get `zws.ErrClosed`.

### Manual service

When using `zh2.NewConn` directly, pass it the options returned by `ws.Wrap`. Service HTTP/2 and then call `ws.Step(now, false)` on the same owner. Use the same clock for all steps. The first step with an opening pending starts its timeout. A callback opening another tunnel during that step uses the same clock sample.

- If `Ready` is true, schedule another turn. For example, a successful response retry can leave a send queued by `OnOpen` for the next turn.
- Otherwise wait for an event or the earliest nonzero `Deadline`. When a deadline is due, call `Step` before feeding the parent more headers.
- Connect `Core.Wake`, the parent’s `Wake` and external readiness to your scheduler. `Binding.Wake()` schedules only a mounted driver. If masking a Pong would block, schedule a step when entropy returns, even with no deadline. [Driver tests](../urex/driver_test.go)

### Drain and shutdown

After GOAWAY, keep driving pending openings until `OnOpen` or `OnOpenError`. The parent withdraws unsent requests. A CONNECT already sent within the peer’s cutoff can succeed, and established siblings can continue.

An unsent CONNECT and one accepted then reset by the peer can both produce `zws.ErrAbnormal`. Retry on another connection only if repeating the operation is safe or you have independent evidence that the peer did not process it. [HTTP/2 request reliability](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.7)

A session failure normally resets only its stream. Connection failure affects every child. The first manual `Step(now, true)` permanently stops WebSocket admission. Keep returning tickets and stepping until `Retired` is true. An active parent can still serve ordinary HTTP. The stopped binding rejects late WebSocket requests with `zws.ErrClosed` without calling `Accept`.

## Application exchanges

The [Go example](../urex/example_session_test.go) sends two edits on one WebSocket. Starting at revision 7, request 17 adds 3 and request 18 adds 5. Each edit uses a fresh `sess` role.

1. Run `takt.Step` to reach the send. Recheck the grant with `cove` on every attempt. When the grant changes, wake the [application driver](../urex/session_shared_test.go). If `Session.Send` would block, keep the same `kont` suspension, payload and deadline.
2. On success, save the session, request ID and ticket before resuming the send once. Track the local write and matching reply independently with `tempo.Both`.
3. In `OnMessage`, match the session and request ID. Another ID leaves the receive pending. A timely match finishes the role and leaves the WebSocket open.

Only a successful `Session.Send` admits the edit. If a send check returns `iox.ErrMore`, forwarding it as a dispatch result to `takt.Advance` would consume the suspension without sending anything. [Admission test](../urex/session_exchange_test.go)

| First event for edit 17 | What remains |
|---|---|
| The write succeeds (`early-return`) | Read and return the ticket. Keep waiting for reply 17. |
| Reply 17 arrives (`late-driver`) | Accept revision 10. Keep the ticket until `Done`, then check and return it. |

On timeout or cancellation, discard the pending receive once. Keep the original session and ID to recognize a late reply. For a [read-only feed](../urex/session_feed_test.go), a fresh receive can take the next item without a request ID.

Run the [two orderings](../urex/session_exchange_test.go) with the [native compiler](verification.md#native-bindings). The example checks `17 10` followed by `18 15`.

```sh
go test -count=1 -v -run '^(ExampleSession_Send|TestEditAdmission|TestSessionReceiptOverlap|TestSessionTurn)$' ./urex
```
