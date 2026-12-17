# Current support

The Go library supplies a reusable client/server RFC 6455 core. The Linux bindings support HTTP/2 Extended CONNECT and server-side HTTP/1.1 Upgrade. Input is incremental and read-only. Applications select provisional chunks or bounded validated messages. Sends, close state and resource retirement are explicit.

The HTTP/2 client can queue an opening for a saved endpoint. Each published session accepts Send, Ping and Close on its original stream. The single-slot regression reopens a tunnel on the same core and checks that only the new handle can deliver a message or receive a Pong. [Session regression](../../urex/binding_test.go) · [Native opening](../../urex/native_test.go)

The HTTP/2 adapter uses cleartext HTTP/2 prior knowledge and tracks each stream by its generation. A server opens a WebSocket session when it accepts its successful CONNECT response for output. A client opens one after validating that response. The adapter wakes on output notifications and cleans up child streams when their parent closes. TLS and ALPN belong to the upstream transport.

The [dedicated server](../../upgrade/example_test.go) uses one urex endpoint per WebSocket. It delivers a session after the local 101 write completes and the provider releases its buffer. It accepts no general HTTP requests. Compression and HTTP/3 remain outside both profiles.

For a backend initiating a tunnel to another service, the outbound Go role uses the same driver as an accepted tunnel. Each peer tracks its own send tickets and close state. See [verification](../verification.md) for the portable and native checks.

Standalone installation requires zws and the versions of zh2, urex and their dependencies selected by the [Go module manifest](../../go.mod) to be available through the chosen distribution channel.

A completed ordinary HTTP stream may leave its DATA loan with the application while a new WebSocket tunnel uses the same parent stream slot. The retained bytes stay readable until return.

The client refuses unsent tunnel openings when the peer sends GOAWAY and continues established siblings. For an admitted CONNECT within the cutoff, the binding can still call `OnOpen` after it validates the peer’s reply. [Opening and shutdown](../architecture.md)
