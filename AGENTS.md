# zws

`zws` runs WebSocket sessions on the `urex` event loop that opened them.

- Use [`zws/urex`](agents/architecture.md#http2-extended-connect) to open or accept HTTP/2 tunnels on a `zh2/urex` connection.
- Use [`zws/upgrade`](agents/architecture.md#http11-upgrade) to accept HTTP/1.1 upgrades on a dedicated listener.
- Use [`zws.Conn`](agents/constraints.md) when you handle the handshake and ordered byte stream.

Keep the `Session` from `OnOpen`. Serialize calls and callbacks on its owner. Copy borrowed data before retaining it. Retry only refused sends. A successful `Send` copies the payload. [Return its ticket](agents/architecture.md#send-tickets) exactly once after completion, even after `OnClose`.

## Request and reply

- Describe each peer’s message sequence with `sess`, as in the [edit example](agents/architecture.md#application-exchanges).
- Use `takt.Step` to reach the next operation.
- Keep the same `kont` suspension across retries.
- Recheck the current grant with `cove` before each attempt.
- Account for bytes before interpreting the `iox` outcome.
- Track the local write and matching reply independently with `tempo.Both`.

For complex exchanges, use [Koto](https://code.hybscloud.com/Koto) to reason about ownership and message order, then compile supported roles to Go through its checked intermediate representation.

## Verify

With Go 1.27+, run `go test -timeout 120s -count=1 -run '^ExampleConn_Send$' .` at the repository root. The example checks that a partial write resumes at the first unsent byte. Try the [loopback echo server](README.md#run-a-local-echo-server) on Linux. For either binding, follow the [Linux checks](agents/verification.md#native-bindings).

[Caller guide](agents/INDEX.md) · [Contributing](agents/AGENTS.md)
