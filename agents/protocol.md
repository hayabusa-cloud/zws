# Protocol

Both adapters use [RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html) framing and message rules. The server supports an [HTTP/1.1 opening](../spec/protocol.md#http11-upgrade) or [HTTP/2 Extended CONNECT](https://www.rfc-editor.org/rfc/rfc8441.html).

Client frames are masked, server frames unmasked. Reserved bits/opcodes, nonminimal lengths, fragmented or oversized controls and invalid UTF-8 are rejected. Fragmentation may interleave Ping/Pong/Close. A text message's final chunk is published only after UTF-8 validation; earlier streaming chunks remain provisional.

The direct server checks GET, Host, the connection upgrade, version 13 and a 16-byte nonce. It declines extensions and authorizes an optional subprotocol. A refused reply closes the connection. A successful reply hands any retained input suffix to the same server core used by HTTP/2.

The H2 adapter validates an http/https target, version 13 and subprotocol selection. It rejects malformed extension offers, accepts valid optional offers without selecting them, and negotiates no extensions. Client Open does not accept extension fields. Server Accept owns route, Origin and authentication policy. On the client, `OnOpen` runs after the binding validates a successful response without `END_STREAM`. On the server, it runs once the core accepts the successful response for output. On either role, Session.Subprotocol reports the selection from session-owned storage until closure. Sec-WebSocket-Key/Accept are not part of this profile.

If HTTP/2 response admission returns `iox.ErrWouldBlock`, including a wrapped error, the server keeps the selection and retries the same opening when service resumes. Its original deadline still applies. An informational response such as `103 Early Hints` leaves the client waiting for the final response.

Pong echoes Ping payload. Local Close still permits Pong replies while awaiting peer Close. Peer Close retires an unsent automatic Pong. Already exposed bytes finish before tunnel EOF. Between peer Close and remote EOF, the receiver still delivers an in-flight Pong and consumes a Ping without queuing a reply. Peer Close ends inbound application data. Close payload is empty or a permitted code plus UTF-8 reason, at most 125 bytes. No-status 1005 constructs an empty payload but never appears on the wire; 1006 and 1015 are also prohibited wire codes. The peer's close does not prove local output completion or tunnel EOF.

RST and early EOF are abnormal closure. Close deadline expiry resets only the H2 stream. Neither binding negotiates DEFLATE or opens an HTTP/3 stream.

When peer Close initiates shutdown, the endpoint commits the response and calls `OnPeerClose` in Closing before it cancels queued commands. The callback can inspect the peer's code and reason or abort with a local cause. An exposed frame keeps its bytes until the lower writer finishes and can complete after `OnClose`.

The synchronous `WsConn` adapter calls `HandleClose` once, with the first valid peer Close's status and reason. Further input bytes return `ErrClosed`, including bytes in the same batch. A server may reply in `HandleClose` or after it returns. If the writer refuses the reply, the session stays in `Closing` and the caller can retry. A successful reply completes the WebSocket handshake and sets `Phase` to `WsPhaseClosed`. The caller owns transport shutdown. [RFC 6455 §5.5.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.1) · [§7.1.5](https://www.rfc-editor.org/rfc/rfc6455.html#section-7.1.5)

If the synchronous writer accepts none of an automatic Pong and returns `iox.ErrWouldBlock`, the server keeps the Ping and any later buffered frames. Call `FeedData(nil)` when the writer becomes ready. The server retries the same echo, then continues with the next frame. [RFC 6455 §5.5.2–3](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.2)
