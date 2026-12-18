# WebSocket protocol

## Opening

Both server bindings validate the opening before calling `Accept`. Check the route, Origin and credentials required by your service. Treat request fields as read-only borrows for this call. Return one offered subprotocol, matching case exactly, or the empty string. A missing `Accept` or a returned error refuses the opening. Do not issue commands or reenter the owner from `Accept`.

| Transport | Request | Success |
|---|---|---|
| [HTTP/1.1 Upgrade](../spec/protocol.md#http11-upgrade) | One GET with Host, Upgrade, Connection, version 13 and a key encoding 16 bytes. The server accepts up to 64 distinct subprotocol offers. | The local 101 write succeeds and the transport releases its buffer. The driver then processes any bytes following the headers. |
| [HTTP/2 Extended CONNECT](https://www.rfc-editor.org/rfc/rfc8441.html#section-5) | CONNECT with `:protocol` set to `websocket`, an HTTP or HTTPS target and version 13. Omit `Sec-WebSocket-Key` and `Sec-WebSocket-Accept`. | The server queues 200 before tunnel DATA. The client validates a final 2xx response without `END_STREAM`. An informational response leaves the opening pending. |

Both bindings decline extensions. The HTTP/2 client cannot offer them. A selected subprotocol must fit in 1,024 bytes. The HTTP/2 client also limits its combined offer to 1,024 bytes, counting one comma between field values. The server can accept a larger list within its header budget. Send distinct names without empty elements. The HTTP/2 server ignores empty list elements but requires at least one name when the field is present. [RFC 6455 §4.3](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.3) · [RFC 9110 §5.6.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-5.6.1)

Wait for [`OnOpen`](architecture.md#service-and-retirement) before using the session. Both mounted drivers check the active opening deadline before handoff. A late success yields `zws.ErrDeadline` through `OnOpenError`. In [manual service](architecture.md#manual-service), apply due deadlines before delivering headers.

## Frames and controls

The [wire specification](../spec/protocol.md) covers masking, minimal lengths, fragmentation and UTF-8. Clients mask every frame. Servers send unmasked frames. The core rejects reserved bits and opcodes. Control frames can interrupt a fragmented message, must fit in 125 payload bytes and cannot be fragmented.

A Pong echoes its Ping payload. A newer Ping can replace a pending automatic Pong until the binding exposes it for output. A Ping ticket reports the local write. Use `OnPong` for the peer response. [RFC 6455 §5.5](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5)

## Closing

Use `CloseNoStatus` with an empty reason for an empty Close payload. Otherwise supply a permitted code and a valid UTF-8 reason of at most 123 bytes. Codes 1005, 1006 and 1015 never appear on the wire.

- Local Close cancels queued, unexposed sends and Pings. Finish the exposed frame. Keep answering Pings until peer Close.
- When the peer initiates closing, the core queues the reply and calls `OnPeerClose` while Closing, before canceling queued commands. The callback can inspect the reason or abort with a local cause.
- Peer Close ends inbound application data and discards an unexposed automatic Pong. Until remote EOF, the core can still deliver an in-flight Pong and consumes Ping without replying.
- A clean close requires local Close completion, peer Close and ordered EOF in both directions. The local EOF may need an [empty output](constraints.md#write-output). Early EOF or reset can end a session abnormally.

The [synchronous adapter](implementation.md#synchronous-adapter) reports the first valid peer Close once through `HandleClose`. Any later bytes yield `ErrClosed`, even in the same batch. A server can reply inside the callback or later. A refused reply leaves the adapter in Closing for retry. After a successful reply, the caller owns transport shutdown.
