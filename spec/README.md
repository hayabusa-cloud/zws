# WebSocket framing and test vectors

Both listeners use the same WebSocket frame format. The [HTTP/2 binding](../urex/binding.go) carries each WebSocket on its own stream. `zh2` handles HTTP/2 framing, HPACK, stream state and flow control. After an [HTTP/1.1 Upgrade](../upgrade/binding.go), the WebSocket uses the entire TCP connection.

## Run the frame tests

With Go 1.27 or later, run the [frame tests](../vectors_test.go) from the repository root. The test binary embeds [frames.json](vectors/frames.json), so you can run it without a server or separate test data.

```sh
go test -count=1 -timeout=120s -run '^TestSharedFrame(Error)?Vectors$' .
```

Go reports `ok` for `code.hybscloud.com/zws` when the tests pass. For each valid frame, the tests check the header, masking key and payload, then re-encode the frame and compare the bytes with the original. For incomplete or invalid frames, they check the error returned by `ParseFrame`.

## Read a frame

The `server_text_hello` vector shows how a server sends `hello` in a single text frame. The first two bytes form the header. The remaining five carry the message.

| Bytes (hex) | Meaning |
|---|---|
| `81` | The high bit sets FIN. The low four bits give the text opcode (1). |
| `05` | The mask bit is clear. The payload length is five bytes. |
| `68 65 6c 6c 6f` | The UTF-8 payload is `hello`. |

In the [partial write example](../engine_example_test.go), the transport writes `81 05 68 65` before blocking. The ticket reports four bytes on the wire and two bytes of payload (`he`). Only `6c 6c 6f` (`llo`) remains for the next write.

See the [protocol guide](protocol.md) for masking, message delivery and the closing handshake.

[Package overview](../README.md) · [Verification guide](../agents/verification.md)
