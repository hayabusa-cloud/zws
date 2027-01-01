# Driving the portable core

Call [`zws.NewConn`](../engine.go) after the WebSocket handshake on an ordered transport. With a [native binding](architecture.md), configure callbacks in `Core` and leave input, output, timers and reuse to the driver.

## Receive messages

| Options | Delivery | When to act |
|---|---|---|
| `AssemblyBytes > 0` | `OnMessage` gets one complete, validated message | Use this for operations that must see the whole message before acting. |
| `AssemblyBytes == 0` (default) | `OnChunk` gets pieces of at most `ChunkBytes` bytes | Use `Begin` and `End` to delimit messages. Keep effects reversible until `End`. A later chunk can fail UTF-8 validation. |

Set `AssemblyBytes` at or below `MaxMessage`. Exceeding `MaxMessage` across fragments gives `ErrMessageTooLong`. Overflowing a smaller assembly buffer gives `ErrBufferFull`. Both errors end the connection.

For [4 KiB echoes](../examples/echo/main_linux.go), set `MaxMessage` and `AssemblyBytes` to 4096. The default `SendBytes` of 16 KiB covers each reply.

## Feed input

Pass a positive step budget to [`Conn.Input(p, quantum)`](../engine_input.go). `InputPair` treats two slices as one read-only input with one budget and one total count.

Account for `n` consumed bytes **before** interpreting the error. If a callback called `Abort`, stop feeding the connection. Check `c.Phase() == zws.WsPhaseClosed` first because `Input` returns the abort cause, which can itself be an `iox` signal.

| Result | Next action |
|---|---|
| `nil` | Supply more transport input when available. A fragmented message may still be open. |
| `iox.ErrMore` | Schedule another turn with the unread suffix `p[n:]`. |
| `iox.ErrWouldBlock` | Wait for more bytes. The core retains partial frame state. |
| Terminal error | Stop feeding the connection. Finish any outstanding write and ticket returns. |

At EOF, call `InputEnd` after consuming the final bytes, including any unread suffix. The low-level [`ParseFrame`](../frame.go) borrows its payload and unmasks it in place. Give it exclusive access to masked data.

## Callbacks

Serialize the connection, its tickets and its output on one owner. Keep callbacks nonblocking.

- Copy message, chunk, Pong and peer Close bytes you need after the callback. They are read-only and valid only during the call.
- Notifications may call `Send`, `Ping`, `Close` or `Abort`. `OnComplete` may return its ticket and immediately reuse the slot while open. Never reenter input, output or `Reuse`.
- Keep `Check` pure. Rejecting a send admits nothing. A receive check runs on each chunk, even with assembly enabled. Return only `nil` or a terminal error on receive. Consumed bytes cannot be retried.
- In client mode, supply a nonblocking, allocation-free `Mask` function that returns a fresh, unpredictable key per frame. If it would block, arrange a wake when entropy returns. Neither `Mask` nor `Check` may reenter the connection. `Wake` only schedules work.

## Write output

Call [`NextOutput`](../engine_output.go) for a frame or ordered EOF. On `iox.ErrWouldBlock`, wait for work or client masking entropy. Repeated calls return the same outstanding output.

1. Offer `out.Bytes()`. If `out.End()` is true, signal EOF after these bytes, even if the slice is empty. If the transport would block, retry this output when writable. Never repeat the [send](architecture.md#send-tickets).
2. Call `out.Accept()` when the transport accepts the output. Keep bytes immutable until release.
3. After release, report the additional wire bytes once, including progress on error. Use `out.Advance(n, err)` for a write attempt. For a completed transport receipt, use `out.Settle(n, err)`. It treats every non-nil error as final, even one wrapping an `iox` signal.

If the last Close byte is written while `out.End()` is true and EOF is still pending, report `out.Advance(n, iox.ErrMore)`. Keep the same output until the transport confirms EOF. Then call `out.Settle(0, err)` with the EOF result.

| Transport result | Next action |
|---|---|
| Short write with `nil` | Continue from `out.Bytes()` on the same output. |
| `Advance` returns `iox.ErrWouldBlock` or `iox.ErrMore` | Keep the output even if the suffix is empty. Report the final result on it. Use `out.Settle(0, nil)` for final success with no further bytes. |
| Terminal failure | Both methods return `nil` after recording the error. Admission stops before `OnComplete`. For `Send` or `Ping`, inspect the ticket. `Conn.Err()` preserves the first close cause. |

## Close and reuse

After `Close`, continue input and output. Use `SetDeadline` to supply a missing close deadline and `Tick` to apply the owner’s clock. The first nonzero deadline wins. A [clean close](protocol.md#closing) requires both Close frames and both transport ends.

`Abort` can run `OnClose` before the last write finishes. Settle accepted output with the transport’s final result. For unaccepted output, call `Advance(0, err)` with a terminal error such as `zws.ErrClosed`. If a finalizer stops commands with `Revoke`, call `Abort` on the owner to finish cleanup.

Call `Reuse` only outside callbacks and after `Retired()` confirms close notification, output release and all ticket returns.

[Check split input, partial writes and ticket return after closure](verification.md#portable-core)
