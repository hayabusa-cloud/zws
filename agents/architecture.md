# Using the native bindings

[HTTP/2 Extended CONNECT](#http2-extended-connect) uses one stream. [HTTP/1.1 Upgrade](#http11-upgrade) takes over the TCP connection. Give each listener its own `urex` runtime. Keep each session and its tickets on the event loop that opened it.

## Service and retirement

Choose [streaming or assembly](constraints.md#receive-messages) in `zws.Options` under `Core`. Keep [callbacks](constraints.md#callbacks) nonblocking. The mounted driver handles I/O and timers.

Authorize [server openings](protocol.md#opening) in `Accept`. An authorized opening can still fail with `OnOpenError`. Wait for `OnOpen` before sending.

| What you have | How long to keep it |
|---|---|
| A message, chunk, Pong or Close reason | Copy what you need before the callback returns. |
| `Session.Subprotocol()` | Borrow the name while live. Copy it to keep it longer. A stale handle or no selection gives `nil`. |
| A core pointer in a callback | If `s, ok := ws.Session(c)` succeeds, keep `s`. The core can serve another peer later. |
| A saved session | Stop sending on `zws.ErrClosed` even if `Valid()` is true. Handles can become stale before `OnClose`. Commands then return `zws.ErrStale`. |
| A send ticket | Return it after completion, even if the session is already stale. |

To abort a sibling on this owner, borrow `c := s.Core()` for this turn. If `c != nil`, call `c.Abort(cause)`.

### Send tickets

`Session.Send` takes one text or binary message. Both `Send` and `Ping` must fit `MaxMessage` and `SendBytes`. Pings also have a 125-byte limit.

| Observation | Next action |
|---|---|
| The call returns an error | Nothing was queued. On `iox.ErrWouldBlock`, retain the payload and retry when capacity, permission or masking entropy returns. On `iox.ErrMore`, follow the callback’s retry policy. |
| The call succeeds | Stop retrying and save the ticket. `Result.Released` is true because the core copied the payload. |
| `OnComplete` runs or `Ticket.Observe()` reports `Done` | Read `Written` for payload bytes, `WireWritten` for the total including framing and `Err` for the local result. Return the ticket even on failure. |
| `OnClose` runs | Record the connection cause. Keep collecting tickets. The [last write](../engine_example_test.go) can finish later with a different error. |

Call `Ticket.Return()` once after completion. An early return gives `iox.ErrWouldBlock`. Success [frees one command slot](../engine_example_test.go) and invalidates all ticket copies. The binding may need [another turn](verification.md#http2-tunnels) to free the session slot.

Track a [matching reply](#application-exchanges) or `OnPong` independently of the ticket.

### Closing a session

Call `Session.Close` and keep polling through the [handshake and both stream ends](protocol.md#closing) before stopping the runtime. The first nonzero deadline wins. If none is set, `CloseTimeout` starts when the driver first sees the closing session, even for a close requested inside a callback. Opening and closing each default to five seconds.

Runtime shutdown forces cleanup. The binding invalidates handles before cleanup callbacks run. Return outstanding tickets as they complete.

## HTTP/1.1 Upgrade

Call `upgrade.New`, use the runtime options returned by `ws.Configure` and mount `ws.Middleware()(handler)` once. The [dedicated server](../upgrade/example_test.go) accepts only inbound WebSocket openings. The default header budget is 16 KiB.

- Inspect `Request.Host`, `Target` (including the raw query), `Origin` and any credentials in `Accept`. Use `Request.Offers` to check a subprotocol. If the response blocks, the driver keeps the decision and rechecks transport permission and the deadline on retry.
- The opening timer starts when the binding receives the endpoint. The driver checks the deadline before calling `Accept`, before each response attempt and after a successful write releases its buffer. A late result gives `zws.ErrDeadline` through `OnOpenError`, even if the peer received 101 or 403. Early EOF while 101 is pending gives `zws.ErrAbnormal`.
- An error from `Accept` refuses the opening. Record it there if you need the original reason. A timeout, a failed policy check or a disconnect can determine the error delivered to `OnOpenError`.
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

Prepare the [CONNECT headers](../README.md#open-an-http2-tunnel-to-another-service). In `OnReady`, call `ws.Open(conn, headers)` for an immediate attempt. To defer or retry, capture `endpoint, ok := h2.Endpoint(conn)` while `conn` is borrowed. If `ok`, keep the endpoint for `ws.OpenEndpoint(endpoint, headers)` on the same owner.

Only a `nil` error queues CONNECT. Handle refusals at the call site. `OnOpenError` covers failures after the client has queued the request.

| Opening result | Next action |
|---|---|
| `nil` error | Save the returned `StreamRef` to identify later `OnOpenError` callbacks. Wait for `OnOpen` to send. |
| `iox.ErrWouldBlock` | Retain the endpoint and headers. Arrange a [wake](#capacity-and-scheduling), then recheck the endpoint, permission and deadline before retrying. |
| `iox.ErrMore` from the request guard | Keep the request and retry according to the guard’s policy. |
| `zws.ErrStale` from `OpenEndpoint` | Check `h2.Connection(endpoint)` immediately. Drop a detached endpoint. If still attached, handle the HTTP/2 request guard’s refusal. |
| `zh2.ErrDraining` or `zh2.ErrClosed` | Stop opening streams on this connection. |
| `zws.ErrClosed` from a stopped binding | Stop submitting WebSocket openings to this binding. |

On a mounted client, `OpenTimeout` starts when HTTP/2 queues CONNECT. Use an application deadline to bound [retries before that point](../urex/opening_test.go).

On a mounted server, `OpenTimeout` starts when the HTTP/2 response first blocks. If the response guard returns `iox.ErrWouldBlock` or `iox.ErrMore`, the binding keeps the selected subprotocol and the original deadline. When permission changes, call `ws.Wake()` or schedule a [manual step](#manual-service). A retry checks permission again without repeating `Accept`.

The mounted server checks the clock before retrying and again before calling `OnOpen`. If the deadline has arrived, `OnOpenError` receives `zws.ErrDeadline`. An expired retry skips the response guard entirely.

The server resets refused streams and reports `OnOpenError`, even when all slots are busy.

### Capacity and scheduling

When an opening finds all slots busy, the next slot release calls `Core.Wake` if configured. Route it and the HTTP/2 parent’s `Wake` to your [application driver](../urex/session_native_test.go). Recheck all pending requests on its next turn. A wake reserves no slot.

`ws.Wake()` schedules the mounted WebSocket driver, for example when a client can mask a pending Pong. If [application permission changes](../urex/session_shared_test.go), wake the application driver itself.

`InputBytes` bounds unread DATA retained per session across parser turns. Overflow resets that stream. The binding consumes the queued suffix before applying `END_STREAM`. If the session is still open without a peer Close, new commands immediately return `zws.ErrStale`. The driver collects completed writes before reporting `zws.ErrAbnormal`.

A blocked DATA write stays with the binding. It waits for credit or command capacity and continues the same frame. A terminal refusal leaves the earlier byte counts and the write error on the ticket. Queued frames that never reached the writer get `zws.ErrClosed`.

### Manual service

Pass the options from `ws.Wrap` to `zh2.NewConn`. Service HTTP/2, then call `ws.Step(now, false)` on the same owner. Use one clock. The first step with an opening pending starts its timeout, including openings from callbacks in that step.

- If `Ready` is true, schedule another turn. For example, a successful response retry can leave a send queued by `OnOpen` for the next turn.
- Otherwise wait for an event or the earliest nonzero `Deadline`. When a deadline is due, call `Step` before feeding the parent more headers.
- Connect `Core.Wake`, the parent’s `Wake` and external readiness to your scheduler. `Binding.Wake()` schedules only a mounted driver. If masking a Pong would block, schedule a step when entropy returns, even with no deadline. [Driver tests](../urex/driver_test.go)

### Drain and shutdown

After GOAWAY, keep driving pending openings until `OnOpen` or `OnOpenError`. The parent withdraws unsent requests. A CONNECT already sent within the peer’s cutoff can succeed, and established siblings can continue.

An unsent CONNECT and one accepted then reset by the peer can both produce `zws.ErrAbnormal`. Retry on another connection only if repeating the operation is safe or you have independent evidence that the peer did not process it. [HTTP/2 request reliability](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.7)

A session failure normally resets only its stream. Connection failure affects every child. The first manual `Step(now, true)` permanently stops WebSocket admission. Keep returning tickets and stepping until `Retired` is true. An active parent can still serve ordinary HTTP. The stopped binding rejects late WebSocket requests with `zws.ErrClosed` without calling `Accept`.

## Application exchanges

The [edit client](../urex/example_session_test.go) sends two requests on one WebSocket. Starting at revision 7, edit 17 adds 3 and edit 18 adds 5. Each runs a fresh [`sess` role](../urex/session_protocol_test.go).

1. Run `takt.Step` to reach the send. Before each attempt, use `step.Observe` to pair the `kont` suspension with current conditions. `PendingIf` checks both capacity and permission using `cove.All`. If permission is pending or `Session.Send` would block, keep the suspension, payload and absolute deadline.
2. On success, record the ticket and the expected session and request ID before resuming the send once. Use `tempo.Both` to track local completion and the matching reply independently.
3. In `OnMessage`, use `ws.Session(c)` to check the session, then match the request ID. Check the deadline when the reply arrives. A timely match completes the receive. Other IDs leave it pending. Here `sess.Close` ends one exchange and leaves the WebSocket open.

Only a successful send advances the role. If `Check` returns `iox.ErrMore`, passing it through `takt.Advance` as a dispatch result would [consume the suspension without sending](../urex/session_exchange_test.go).

If the [session starts closing](../urex/session_turn_test.go) while the client waits for permission, discard the pending send. If the request has already gone out, keep matching replies during the handshake.

| First observation for edit 17 | What remains |
|---|---|
| Local completion (`early-return`) | Check the result and return the ticket. Keep waiting for reply 17. |
| Reply 17 (`late-driver`) | Accept revision 10. Keep the ticket until `Done`, then check and return it. |

If cancellation or timeout wins, discard the pending receive once. Keep the session and ID to recognize late replies. In [this example](../urex/session_turn_test.go), a late match before a separate cutoff can allow the next edit. The original outcome stays final.

The server reserves space for the reply before applying the edit. If sending blocks, retry the saved reply without applying the edit again.

[Check both event orders](verification.md#request-and-reply) · [Receive a feed without request IDs](../urex/session_feed_test.go)
