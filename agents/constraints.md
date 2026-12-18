# Driving the portable core

Use [`zws.NewConn`](../engine.go) after the WebSocket handshake succeeds on an ordered transport. With a [native binding](architecture.md), let the driver handle input, output, timers and storage reuse. The same message callbacks and [send tickets](architecture.md#send-tickets) apply in both cases.

## Receive messages

Choose the delivery mode before creating the connection.

| Options | Delivery | When to act |
|---|---|---|
| `AssemblyBytes > 0` | `OnMessage` gets one complete, validated message | Use this for operations that must see the whole message before acting. |
| `AssemblyBytes == 0` | `OnChunk` gets pieces of at most `ChunkBytes` bytes | Use `Begin` and `End` to delimit messages. Keep effects reversible until `End`. A later chunk can fail UTF-8 validation. |

`MaxMessage` bounds the entire message across fragments. Set `AssemblyBytes` to the largest message you want to assemble, up to `MaxMessage`. Exceeding the message limit gives `ErrMessageTooLong`. Exceeding the smaller assembly buffer gives `ErrBufferFull`. Both end the connection.

Pass a positive step budget to [`Conn.Input(p, quantum)`](../engine_input.go). Account for `n` consumed bytes **before** interpreting the error. `InputPair` treats two slices as one read-only input with one budget and one total count.

| Result | Next action |
|---|---|
| `nil` | Supply more transport input when available. A fragmented message may still be open. |
| `iox.ErrMore` | Schedule another turn with the unread suffix `p[n:]`. |
| `iox.ErrWouldBlock` | Wait for more bytes. The core retains partial frame state. |
| Terminal error | Stop feeding the connection. Finish any outstanding write and ticket returns. |

Call `InputEnd` only after processing all bytes before EOF. The low-level [`ParseFrame`](../frame.go) borrows its payload and unmasks it in place. Give it exclusive access to masked data.

## Callbacks

Serialize the connection, its tickets and its output on one owner. Keep callbacks nonblocking.

- Copy message, chunk, Pong and peer Close bytes you need after the callback. They are read-only and valid only during the call.
- Notifications may call `Send`, `Ping`, `Close` or `Abort`. `OnComplete` may return its ticket. Never reenter input, output or `Reuse`.
- Keep `Check` pure. Rejecting a send admits nothing. A receive check runs on each chunk, even with assembly enabled. Return only `nil` or a terminal error on receive. Consumed bytes cannot be retried.
- In client mode, supply a nonblocking, allocation-free `Mask` function that returns a fresh, unpredictable key per frame. If it would block, arrange a wake when entropy returns. Neither `Mask` nor `Check` may reenter the connection. `Wake` only schedules work.

## Write output

1. Queue a [send or Ping](architecture.md#send-tickets). Call [`NextOutput`](../engine_output.go) to borrow the next frame or EOF. On `iox.ErrWouldBlock`, wait for work or masking entropy.
2. Offer `out.Bytes()` to the transport. Call `out.Accept()` when it accepts the output. Keep the bytes immutable and wait for the transport to release them.
3. Call `out.Advance(n, err)` with the **additional wire bytes** written, including any progress on error. A short successful write leaves a suffix. Continue from `out.Bytes()` on the same output.
4. With `iox.ErrWouldBlock` or `iox.ErrMore`, the output remains live even if its suffix is empty. Report the final result on that output. When `out.End()` is true, finish the local transport direction. If only EOF confirmation remains, call `out.Advance(0, nil)` once it arrives.

A terminal write error stops admission before `OnComplete`. `Advance` returns `nil` after recording the error. Inspect the ticket for the write result and `Conn.Err()` for the first close cause. After a successful write, `OnComplete` can return the ticket and reuse its slot if the session still accepts sends.

## Close and reuse

After `Close`, continue input and output. Use `SetDeadline` to supply a missing close deadline and `Tick` to apply the owner’s clock. The first nonzero deadline wins. A [clean close](protocol.md#closing) requires both Close frames and both transport ends.

`Abort` can run `OnClose` while the transport still holds a frame. If a finalizer uses `Revoke` to stop commands without callbacks, follow it with `Abort` on the owner. Wait for callbacks to return and `Retired()` to report close notification, output release and all ticket returns before calling `Reuse`.

Run the [portable examples](../engine_example_test.go) from the repository root. They check a split input frame, a write that resumes at `llo` and a write that finishes after `OnClose`.

```sh
go test -count=1 -v -run '^(ExampleNewConn|ExampleConn_Send|ExampleTicket_Observe)$' .
```
