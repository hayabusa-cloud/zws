# Implementation and migration

[Caller guide](INDEX.md) · [Contributor guide](AGENTS.md) · [Verification](verification.md)

## Portable core

| Responsibility | Source |
|---|---|
| Storage, role, deadlines and reuse | [engine.go](../engine.go), [role.go](../role.go) |
| Incremental input, UTF-8 and message delivery | [engine_input.go](../engine_input.go) |
| Command queue, controls, output and partial writes | [engine_output.go](../engine_output.go) |
| Byte counts, completion and slot return | [engine_ticket.go](../engine_ticket.go) |
| Wire format, masking, close codes and errors | [frame.go](../frame.go), [mask.go](../mask.go), [close.go](../close.go), [const.go](../const.go), [error.go](../error.go) |

Validate the [frame rules](protocol.md#frames-and-controls) before delivery. Restart the mask offset on each frame and carry UTF-8 state across fragments. Unmask read-only input into bounded scratch storage. Clip callback slices to their length, including the send guard’s payload.

Expose application frames in admission order, even after immediate reuse of a lower slot. Close and automatic Pong use reserved storage and can take priority between frames. Cancel unexposed commands in slot order. An abort inside a cancellation callback fixes the cause immediately. Finish the cancellation pass before `OnClose`. [Queue tests](../engine_order_test.go)

Within one generation, admissions minus successful ticket returns equals the occupied slot count. `Retired` also requires close notification and output release. `Reuse` resets both counts together.

### Synchronous adapter

Use [`WsConn`](../conn.go) with a [handler](../handler.go) and a `WriteFunc` that consumes or copies the whole frame before returning. The encoded slice has no spare capacity. Return `iox.ErrWouldBlock` only if the writer accepted zero bytes. Client mode only receives. For incremental writes or client sends, use [`Conn`](constraints.md).

| Event | What to do |
|---|---|
| The automatic Pong would block | The Ping and subsequent frames stay buffered. Call `FeedData(nil)` when the writer is ready. |
| The batch exceeds the remaining [receive space](../recvbuf.go) | `FeedData` refuses the entire batch with `ErrBufferFull`. If each frame fits, split at a frame boundary and retry. |
| [Reassembly](../message.go) or the writer reports `ErrBufferFull` during processing | Earlier messages may already have been delivered. Replaying the batch can duplicate them. |
| `HandleClose` runs | Follow the [synchronous close rules](protocol.md#closing). |

## Linux binding

Both adapters use `urex` on Linux 6.18+ with `io_uring`. The root package can be imported independently. The [module manifest](../go.mod) selects dependencies for both adapters.

| HTTP/2 responsibility | Source |
|---|---|
| Mount the binding, delegate ordinary streams and handle parent closure | [urex/binding.go](../urex/binding.go) |
| Validate CONNECT, select the subprotocol and call `OnOpen` | [urex/opening.go](../urex/opening.go) |
| Track sessions, occupied slots and parent identities | [urex/session.go](../urex/session.go), [slots.go](../urex/slots.go), [routes.go](../urex/routes.go) |
| Schedule work, apply deadlines and return parent tickets | [urex/driver.go](../urex/driver.go) |

### HTTP/2 service order

- Parse borrowed DATA directly when no input is pending. Copy only the unread suffix into the ring. `InputPair` preserves one parser budget and the same guard and callback boundaries across a wrap. Process buffered Close before applying `END_STREAM`.
- Collect completed parent tickets in slot order. Try at most one parent command per session per turn, with previously refused offers first in their original order. With multiple sessions the driver compacts the waiting list in place.
- In [manual service](architecture.md#manual-service), request another turn when a ticket completes after its check or work arrives after the session’s visit. Mark a successful opening retry before `OnOpen` can enqueue a send.
- Check the core phase before requesting output. A live client’s mask provider can itself return `ErrClosed`. Propagate that failure. On `iox.ErrWouldBlock`, retain the control and wake the mounted driver or manual scheduler when entropy returns.

### HTTP/2 completion

`Wrap` caps `WriteBytes` at the parent’s command capacity. Split an output into the fewest commands, aligning to DATA boundaries when possible without adding a command. Limited flow credit can split it further. A DATA frame can span multiple transport records.

Return the opening ticket on completion. For DATA, wait for completion and release, apply the reported count once, then return the parent ticket. Recheck the close deadline before either the final DATA result or peer EOF completes the handshake. If the parent closes cleanly, finish any ordered input and final write still held by a closing child.

A callback can abort a sibling. Recheck its state and reset the original failed stream while its identity is available. Reuse the session slot only after both parent tickets are back and the core has retired. An ordinary HTTP body loan can remain readable across stream slot reuse until its owner returns it.

## Direct server

| HTTP/1.1 responsibility | Source |
|---|---|
| Mount the byte stream, reserve slots and revoke handles at disconnect | [upgrade/binding.go](../upgrade/binding.go) |
| Read one bounded request and prepare the response | [opening.go](../upgrade/internal/handshake/opening.go), [syntax.go](../upgrade/internal/handshake/syntax.go) |
| Validate shared subprotocol and extension syntax | [internal/offer](../internal/offer/syntax.go) |
| Service frames, half-close and release resources | [upgrade/driver.go](../upgrade/driver.go) |
| Bind commands to the original endpoint | [upgrade/session.go](../upgrade/session.go) |

Keep the original endpoint and opening deadline through retries. A retained loan prevents another receive. Feed any suffix after a successful opening and return the loan once consumed or abandoned. Service waiting writers before fresh offers. A returned loan or receipt can supply credit to an earlier waiter.

Write one record at a time, up to 8 KiB. Collect its result and release before advancing the frame. On disconnect, preserve a failed record’s error. A successful record can still leave a suffix, so complete the unfinished frame with the stop cause. Check the clock again when both TCP directions end. Reaching the deadline yields `zws.ErrDeadline` even if the transport finished earlier.

## Migration

If you used `zws.Server.Middleware` during development, switch to [`wsurex.Binding`](../urex/example_test.go). Pass the options from `ws.Wrap` as `h2urex.Options.Core` and [mount the composed middleware once](architecture.md#http2-extended-connect).
