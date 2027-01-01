# zws protocol surface

## Frame Codec

```text
frame =
  fin: Bool
  opcode: UInt4
  masked: Bool
  payload_len: UInt7 | UInt16 | UInt63
  mask_key?: Bytes4
  payload: Bytes
```

This codec accepts the base WebSocket frame format. It rejects reserved bits and reserved opcodes. Control frames must be final and must carry at most 125 bytes.

The raw Go codec reports the following frame errors.

| What `ParseFrame` encounters | Error |
|---|---|
| It needs more header or payload bytes to finish the frame. | `iox.ErrWouldBlock` |
| A reserved bit is set. | `ErrReservedBits` |
| The opcode is outside the supported set (0, 1, 2, 8, 9, 10), or the payload length uses a longer encoding than necessary. | `ErrProtocolViolation` |
| The high bit of a 64-bit payload length is set, or a control frame is fragmented or exceeds 125 bytes. | `ErrPayloadLimit` |

On success, `ParseFrame` returns a payload slice that shares the input buffer. It unmasks a masked payload in place. `EncodeFrame` accepts a payload that overlaps its destination and uses the shortest length encoding. For a masked frame it writes the supplied key and masks the payload in its final position. If the destination is too short, it returns zero and leaves the buffer untouched.

`FrameSize(payloadLen, masked)` gives the exact reservation, or `-1` if the payload length is negative or the total exceeds a Go `int`. Each `Conn` send slot reserves a frame for the smaller of `MaxMessage` and `SendBytes`. Supplying a mask provider reserves room for the key so a retired server can be reused as a client.

The raw codec accepts masked and unmasked frames. `Conn.Input` checks masking for the receiver’s role and leaves the caller’s input intact by copying masked chunks into its scratch buffer.

## Role Policy

Clients mask every frame they send. Servers send every frame unmasked.

The Go core supports both roles over an established ordered transport. A service initiating a tunnel supplies fresh unpredictable masks for its outgoing frames. The native HTTP/2 adapter checks the opening request on the accepting side and the response on the initiating side.

## Close Payload

```text
close_payload =
  empty
  | uint16_be(code) + utf8(reason)
```

Valid wire close codes are `1000..1003`, `1007..1014`, `3000..3999` and `4000..4999`. Code `1004` is reserved; `1005`, `1006` and `1015` are never encoded on the wire.

`ParseClosePayload` returns `ErrProtocolViolation` for a one-byte payload, an invalid wire code, or an invalid UTF-8 reason. A payload longer than 125 bytes exceeds the control-frame limit and returns `ErrPayloadLimit`.

When encoding a wire code, the reason may occupy at most 123 bytes. `EncodeClosePayload` returns `ErrPayloadLimit` if the reason exceeds that limit and `ErrProtocolViolation` if the code or UTF-8 is invalid. With `CloseNoStatus`, an empty reason produces an empty close payload. Supplying a reason with `CloseNoStatus` returns `ErrProtocolViolation`.

`EncodeClosePayload` appends to the caller’s destination. The reason can share the same backing array, including when the append needs a larger array.

## HTTP/1.1 Upgrade

The [server](../upgrade/binding.go) accepts a single HTTP/1.1 GET in origin form. The default limit is 16 KiB through the final blank line. Supply one Host, a Connection list containing Upgrade, a websocket upgrade offer, version 13 and a base64 key encoding 16 bytes. The server validates syntax and passes the raw target, Host, optional Origin and header fields to the application. A body, transfer coding or Expect field is outside this profile.

The server accepts up to 64 distinct subprotocol names and selects at most one, matching case exactly. A selected name can contain up to 1,024 bytes. The response uses the encoded key and the WebSocket GUID to compute Sec-WebSocket-Accept. [RFC 6455 §4.2](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2) · [Extension syntax](https://www.rfc-editor.org/rfc/rfc6455.html#section-9.1)

A malformed opening receives 400. An unsupported version also receives the supported version in the response. Authorization failure receives 403 and header exhaustion receives 431. The server closes after a rejection. Timeout or transport failure can close the connection before a response is sent. After a successful 101 write, the rest of the byte stream carries WebSocket frames in both directions.

## HTTP/2 Boundary

`zws` owns WebSocket frame and message semantics. `zh2` owns HTTP/2 Extended CONNECT syntax, DATA transport, stream reset, HPACK, and flow control. `zws/urex` validates the WebSocket opening profile, including version and subprotocol selection. A client can use the tunnel once it receives and validates a successful opening response.

## Streaming and Closure

Input chunks are read-only. Chunk consumers may see part of a message before validation finishes. With bounded assembly enabled, the message callback receives the whole message after validation. The mask starts at position zero for each frame. UTF-8 validation continues across fragments of the same text message. A continuation without an open message, or a new data opcode during fragmentation, fails the connection. Interleaved control frames do not enter message assembly. An automatic Pong carries its Ping’s payload. A later Ping may replace a pending Pong until that Pong has been exposed for output.

Send tickets describe local progress. They give the sender no evidence that the peer processed the message.

- `Input` reports how many bytes it consumed, including on error. The caller retains the suffix `bytes[consumed:]`.
- If `Send` returns an error, it has accepted no command. On success, it has copied the source and the caller can reuse it. The ticket reports when the command finishes locally.
- Keep exposed output bytes immutable until the transport releases them. Report each wire prefix once, including progress on error. With `Advance`, `iox.ErrWouldBlock` and `iox.ErrMore` keep the output outstanding even after the last byte. With `Settle`, a completed write’s error is final. A successful short write leaves the suffix available in either case.
- After sending Close, keep output available for Pong until the peer sends Close. Once both Close frames have been exchanged, the local transport can send EOF. If the Close bytes have already been sent, `Output.End()` is true and `Output.Bytes()` is empty. Call `Advance(0, nil)` on that output once the lower transport confirms EOF.

A clean close requires sending the local Close, receiving the peer’s Close and completing tunnel EOF in both directions. An early EOF or reset is abnormal. Exposed output and completed tickets can outlive logical closure and must retire before connection storage is reused.

A peer can send its Close while a Ping is in flight in the other direction. The peer can then send the corresponding Pong before it receives the response Close. Until ordered remote EOF, the receiver delivers that Pong to its observer and consumes a subsequent Ping without replying. The first peer Close ends application data in that direction.

## Extensions

Both bindings validate extension syntax and send uncompressed messages. Neither selects an extension.
