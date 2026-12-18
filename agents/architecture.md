# Architecture

Choose the listener by the handshake you expect. Both bindings use `zws.Conn` on a serialized `urex` owner. You can share message handlers and `zws.Options` across listeners. Each session stays on the owner that opened it.

| Opening | Session identity | Server requirements before `OnOpen` | Scope of a session failure |
|---|---|---|---|
| [HTTP/2 Extended CONNECT](#http2-extended-connect) | HTTP/2 stream and session slot generations on the original connection | `zh2` queues the successful response ahead of tunnel DATA. The binding checks any active opening deadline. | One stream while the parent remains healthy |
| [HTTP/1.1 Upgrade](#http11-upgrade) | One `urex` endpoint generation | The driver observes a successful 101 write and buffer release before the opening deadline. | One TCP connection |

For `wss://`, terminate TLS upstream and route the two protocols to separate cleartext listeners. Use HTTP/2 prior knowledge on the CONNECT listener. The Upgrade listener handles inbound WebSocket openings only.

## Service and retirement

Keep the `Session` from `OnOpen` for later `Send`, `Ping` and `Close` calls. A stale handle cannot act on a reused slot. To abort a sibling from a callback on the same owner, borrow its core with `Session.Core()` and call `Abort(cause)` if the result is non-nil. Borrow the core again on each turn.

### Send tickets

| Observation | What the caller can do |
|---|---|
| `Send` or `Ping` returns an error | The command was never queued. Keep the payload if a retry is appropriate. |
| The call returns a ticket | `Result.Released` means the caller can reuse the input buffer. The transport can still be writing the frame. |
| `OnClose` runs | Read the connection’s first terminal cause. An exposed frame can still have a pending write. |
| `OnComplete` runs or `Ticket.Observe` reports `Done` | Inspect the byte counts and write error, then call `Return` exactly once. All ticket copies share the same slot. |

For example, a deadline can expire while the transport holds a frame. The connection reports the deadline. When the transport releases the frame, the ticket records the bytes written and any write failure. [ExampleTicket_Observe](../engine_example_test.go) shows the callback order. The [Upgrade regression](../upgrade/ownership_test.go) checks two ways to stop a split write at the same byte count.

The binding keeps the session slot until the driver finishes transport work and the application returns its tickets. Returning a ticket wakes the binding. Allow another turn for reclamation.

### Closing a session

Start `Close` before runtime shutdown and keep polling through the handshake and both stream ends. Both drivers preserve the first deadline. If none is set, the driver starts `CloseTimeout` when it observes the closing session. A mounted driver samples the clock at that point, including when a callback requests Close partway through a turn. Manual HTTP/2 service uses the time supplied to `Step`.

A local Close still allows required Pong replies until the peer sends Close. If the local Close frame has already finished, the core can issue an empty output to end the local direction. Runtime shutdown forces cleanup.

## HTTP/1.1 Upgrade

[Create the binding](../upgrade/example_test.go) with `upgrade.New`, call `Configure` on the dedicated runtime options, and mount `Middleware()` once. The [binding](../upgrade/binding.go) reserves a header buffer, a response buffer and a server core per slot.

The driver validates one request and calls `Accept` with read-only fields borrowed for that call. Check the host, raw target, Origin and credentials. Select an offered subprotocol or return the empty string. A nil callback refuses the opening. If output blocks, the driver rechecks permission and the original deadline before retrying the stored response.

Wait for `OnOpen` before using the session. The driver checks the deadline again after collecting the write result. If the deadline has arrived, `OnOpenError` reports `zws.ErrDeadline` even if the peer already received the 101 response.

### Input and output

A retained input block prevents another receive on that endpoint. After `OnOpen`, the driver feeds any bytes following the headers to the core. It returns the loan as soon as the core consumes the suffix.

If the shared budget cannot cover an input loan, the stream cannot replay the bytes it already delivered. The affected session becomes stale immediately. The driver reports `zws.ErrBufferFull` through `OnClose`.

An unexpected EOF while the 101 response is pending prevents publication. The driver calls `OnOpenError` with `zws.ErrAbnormal`. On an open session, EOF without a peer Close invalidates the handle immediately. The driver still collects earlier writes and reports the session outcome through `OnClose`.

The driver writes one native record at a time, up to 8 KiB each. It waits for both completion and release, then advances the frame by the exact count. On disconnect, a failed record supplies the write error. Even a successful record can leave an unsent suffix. In that case the driver uses the reason it stopped to finish the ticket.

An input loan and an output record each need a policy reservation. The driver keeps blocked writers in visit order ahead of new handshakes and sends queued by completion callbacks. It continues processing input, deadlines and returns. A later visit that returns a loan or receipt wakes the waiting writers. If the application holds a reservation, call `Wake` on the owner after returning it. [Shared record tests](../upgrade/scheduling_test.go)

### Disconnect and reconnect

An ordinary disconnect invalidates only that endpoint’s session. When the runtime notifies the binding of shutdown, all its sessions become stale before the first disconnect callback. New commands return `zws.ErrStale`. Collect and return any outstanding tickets as they complete.

The driver waits for the transport to confirm the end of output before completing the final Close. Once both TCP directions end, it checks the clock again. Reaching the deadline yields `zws.ErrDeadline` even if the transport finished earlier.

The finalizer revokes access before descriptor reuse. The driver still collects outstanding writes and returns input loans. Transport capacity and WebSocket slots can become available at different times. For example, a receive may still be settling after a timeout. If transport policy refuses a new connection, the runtime handles it before the binding sees it. If `urex` admits the connection while every WebSocket slot is occupied, the driver reports `OnOpenError` for that exact endpoint, even if another service has since closed it. [Opening and retirement tests](../upgrade/ownership_test.go)

## HTTP/2 Extended CONNECT

`urex.ByteStream` supplies TCP bytes to `zh2/urex`. One HTTP/2 parser handles the connection. `zws/urex` routes WebSocket streams to their sessions and forwards unrelated streams to the original HTTP callbacks.

1. Call `wsurex.New` with bounded capacities and message callbacks. Supply `Accept` on a server and `Core.Mask` on a client.
2. Pass the options returned by `ws.Wrap(h2Options)` to `h2urex.New`. Preserve the wrapped callbacks.
3. Call `h2.Configure(runtimeOptions)` to select the same byte stream and policy.
4. Mount `ws.Middleware(h2)(handler)` once. It includes the HTTP/2 binding. Pass the handler and options to `urex.ListenAndServe` as in the [server example](../urex/example_test.go), or start and poll the runtime on one owner.

### Opening a tunnel

The client supplies `:method` CONNECT, `:protocol` websocket, the target pseudo-fields and WebSocket version 13. Call `ws.Open(core, headers)` inside `OnReady`. To defer the request, save the endpoint from `h2.Endpoint(core)` there and call `ws.OpenEndpoint(endpoint, headers)` later on that owner. A retired endpoint or one from another binding yields `zws.ErrStale`.

Only a successful call queues a request and returns a stream. Keep the stream reference to identify the opening in `OnOpenError`. Once the client validates the response and checks the deadline, `OnOpen` supplies the `Session` for WebSocket commands.

A server that refuses the opening resets that stream and reports `OnOpenError` even when all slots are occupied. Resets for ordinary HTTP streams still reach `OnReset`.

On a mounted client, `OpenTimeout` starts when HTTP/2 admits CONNECT. On a mounted server it starts when the response first blocks. Both sides check the original deadline immediately before `OnOpen`. If a response retry starts on time but finishes at or after the deadline, the server reports `zws.ErrDeadline` through `OnOpenError`.

The client offers distinct subprotocol tokens. The server ignores empty list elements across field lines and requires at least one token when the field is present. It may select one offered name or omit the selection. [RFC 6455 §4.3](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.3) · [RFC 9110 §5.6.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-5.6.1)

Each session reserves 1,024 bytes for negotiation. The client stores the `sec-websocket-protocol` values with one comma between fields. The server stores only the selected name and can accept a larger offer if the selection fits. Exceeding the local limit yields `ErrOpening`. The parent also enforces its own header limits.

### Capacity and scheduling

On `iox.ErrWouldBlock`, retain the endpoint and headers. When an opening finds all session slots busy, the next slot release triggers `Core.Wake` if configured. One wake can cover several requests and reserves no slot. Connect the parent’s `Wake` and relevant policy and lifecycle changes to the same [application driver](../urex/session_native_test.go). Use wake callbacks only to schedule work. Retry outside the callback on the owner after checking the endpoint, permission and deadline again.

When the input queue is empty, the parser reads directly from the HTTP/2 callback. The binding copies only the unread suffix into a circular buffer before the borrow ends. Further arrivals follow the queued bytes in order. A suffix that exceeds the remaining capacity resets that stream.

The driver passes both sides of a wrap to [`Conn.InputPair`](../engine_input.go) with one step budget. A wrap inside a payload chunk uses the core's existing scratch space. The guard and callback see the same chunk as they would in contiguous storage.

The binding processes all buffered bytes before applying `END_STREAM`. If the WebSocket is still open at that point, its session immediately becomes stale. New commands return `zws.ErrStale`, including commands issued from a completion callback. The driver collects completed writes before reporting `zws.ErrAbnormal` to `OnClose`.

[`Binding.Session`](../urex/session.go) locates a callback's core through a fixed index built at startup. A single-slot binding checks its only core directly. A core can serve a later connection, so retain the generation-checked `Session` from `OnOpen` for future commands.

Each driver step collects completed parent tickets before offering more commands. The driver tries at most one command per session per turn. Blocked responses and DATA writes go ahead of fresh offers in the next turn. A sender that queues another message in its completion callback can therefore yield the next command slot to a sibling waiting to send Close. Flow credit, policy and other HTTP/2 users still affect progress.

The parent copies DATA on admission. The binding records the exact byte count when the parent ticket settles. On `iox.ErrWouldBlock`, it keeps the same frame and waits for a wake before retrying the unsent suffix. A blocked flow window needs no polling loop.

If HTTP/2 rejects a DATA command with a terminal error, the WebSocket ticket reports that error and all bytes written by earlier commands for the frame. Queued frames that never reached the writer receive `zws.ErrClosed`.

For each output, the binding minimizes the number of commands within the effective write limit. Where possible, it aligns command boundaries to the parent’s DATA payload size without adding commands. With continuous credit this also minimizes DATA frames among those sequences. Smaller window grants can split a command further. A single DATA frame can span several native records with a one-block output budget. A receiver using assembly still gets one callback per complete message.

### Manual service

For manual service, pass the options returned by `Wrap` to `zh2.NewConn`. Schedule `Binding.Step` on the same owner after servicing HTTP/2. Use the same clock on every call. The first step with an opening pending starts its timeout. If a callback opens another tunnel during that step, its timeout starts at the same clock sample. When a deadline is due, call `Step` before feeding the parent more headers.

Schedule another turn immediately if `Ready` is true. For example, a successful response retry uses the session’s offer for this turn. A send queued by `OnOpen` needs the next turn. A reset can also complete a ticket after the driver has already checked it.

`Binding.Wake()` schedules only the mounted `urex` driver. In a manual loop, route `Core.Wake`, the parent’s `Wake` and external readiness signals to your scheduler. When idle, wait for the next event or the earliest nonzero deadline. Run `Step` after the callback returns.

For example, if masking a Pong returns `iox.ErrWouldBlock`, schedule a turn when entropy becomes available, even if `Ready` was false and `Deadline` was zero. [Driver tests](../urex/driver_test.go)

### Drain and shutdown

The WebSocket binding stops accepting work when its driver receives `Stop` or a manual owner calls `Step(now, true)`. Each application driver should stop issuing commands at its own notification. Session handles become stale before cleanup callbacks run. Return outstanding tickets and continue manual service until `Retired` is true.

An HTTP/2 parent can outlive the binding. A late WebSocket CONNECT on that parent resets only its stream and reports `zws.ErrClosed` to `OnOpenError` without calling `Accept`. Ordinary HTTP requests still reach the parent handler.

A draining parent returns `zh2.ErrDraining` for new openings even if all slots are occupied. A closed core still attached to the binding returns `zh2.ErrClosed`.

If GOAWAY arrives while an opening is pending, keep driving HTTP/2 and the WebSocket binding until `OnOpen` or `OnOpenError` resolves it. `zh2` withdraws unsent requests. A CONNECT already sent on a stream within the peer’s cutoff can still succeed. Established siblings can continue.

The client can receive `OnOpenError` with `zws.ErrAbnormal` both when CONNECT stayed in the local queue and when the server accepted it and then reset the stream. Retry on a new connection only if repeating the operation is safe or you have independent evidence that the peer did not process it. [HTTP/2 request reliability](https://www.rfc-editor.org/rfc/rfc9113.html#section-8.7)

Either the last DATA result or the peer’s END_STREAM can finish the close handshake. Check the deadline before reporting a clean close. Account for bytes and return the parent ticket even after expiry. If the parent closes cleanly, process the last write result and any retained input ending in END_STREAM before deciding the session outcome.

A connection failure affects all streams. A timeout on a healthy parent resets only the affected stream. A callback can abort another session, so recheck its state before releasing the slot. Reset the original failed stream while its identity is available, even if a held application ticket delays reuse.

## Application exchanges

The [typed edit example](../urex/example_session_test.go) sends two edits over one WebSocket. Request 17 adds 3 to revision 7. The reply carries ID 17 and revision 10. Request 18 adds 5 and gets revision 15. Each exchange uses a fresh `sess` role.

1. Run `takt.Step` to reach the send. Check the current grant with `cove` before each attempt. On `iox.ErrWouldBlock` from `Session.Send`, keep the same `kont` suspension and payload until the owner can retry. A send check that returns `iox.ErrMore` also refuses admission.
2. On success, save the ticket, session and request ID before resuming the send once. Track the local write and the peer reply independently with `tempo.Both`.
3. In `OnMessage`, accept a timely reply for that session and ID. A different ID leaves the receive pending. Copy any bytes you need after the callback. Ending the role leaves the WebSocket open.

The [exchange tests](../urex/session_exchange_test.go) exercise both orders for the first edit.

| First event | Next action |
|---|---|
| The write succeeds (`early-return`) | Check the result, return the ticket once and keep waiting for reply 17. |
| Reply 17 arrives (`late-driver`) | Finish the receive. Keep the ticket until `Done`, then check the result and return it once. |

Canceling a receive consumes its wait once. Keep the original session and ID to recognize a late reply. A [read-only feed](../urex/session_feed_test.go) can keep the next item for a fresh receive without a request ID.

When a grant changes, record it and wake the [application driver](../urex/session_shared_test.go) on the same owner. Wakes may coalesce.

Run the example and tests from the repository root with the [native toolchain](verification.md). The example checks the output `17 10` followed by `18 15`.

```sh
go test -count=1 -v -run '^(ExampleSession_Send|TestEditAdmission|TestSessionReceiptOverlap|TestSessionTurn)$' ./urex
```
