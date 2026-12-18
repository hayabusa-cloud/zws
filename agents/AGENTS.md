# Using zws

Start with the [caller guide](INDEX.md). Choose the opening protocol, keep the session from `OnOpen` and [return each completed ticket](architecture.md#send-tickets) once.

## Contributing

Read the [source map](implementation.md), [code rules](code-rules.md) and [verification steps](verification.md) for the affected layer.

The portable Go core owns WebSocket bytes and session state. On Linux, `zws/urex` attaches to a zh2 binding for HTTP/2 Extended CONNECT. `zws/upgrade` handles HTTP/1.1 WebSocket openings on a dedicated urex byte stream. The two adapters share field syntax and the established WebSocket core. Keep native I/O and retirement with urex.

Serialize endpoint calls, preserve borrowed/owned lifetimes and distinguish admission, local completion and release. Keep execution storage bounded and provision it before activation. Validate untrusted wire input at its owning layer. No hidden waits, locks or goroutines.

Keep both HTTP/2 roles on the same owner. An outbound tunnel uses the same admission, completion and retirement rules as an inbound tunnel. Keep application decisions in the calling service.

Public performance documents provide reproducible commands. Report wire conformance, allocation measurements and runtime checks separately.
