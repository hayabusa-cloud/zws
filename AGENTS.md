# Using zws

- Use [zws/urex](agents/architecture.md#http2-extended-connect) to open or accept WebSockets over HTTP/2. Create the HTTP/2 binding with the options from `ws.Wrap`. Use the runtime options from `h2.Configure` and mount `ws.Middleware(h2)` once.
- Use [zws/upgrade](agents/architecture.md#http11-upgrade) to accept HTTP/1.1 upgrades on a dedicated listener. Use the runtime options from `ws.Configure` and mount `ws.Middleware()` once.
- For your own ordered transport, [drive `zws.Conn`](agents/constraints.md) after the handshake.

Keep the `Session` from `OnOpen` on its original event loop. Serialize calls and [callbacks](agents/constraints.md#callbacks). Keep `Check` pure and use `Wake` only to schedule work.

## Messages and tickets

[Stream chunks](agents/constraints.md#receive-messages) with `OnChunk` or set `AssemblyBytes > 0` for `OnMessage`. Copy borrowed bytes before leaving the callback if you need them later.

- If `Send` would block, keep the payload and retry when capacity, permission or masking entropy returns.
- Success copies the payload. Stop retrying. Inspect the [local result](agents/architecture.md#send-tickets) and return the ticket once when `Done`, even after `OnClose`.
- Match [replies](agents/architecture.md#application-exchanges) according to your application protocol. A reply can arrive before the write completes.

## Compose operations

Choose roles that explain progress, ownership and the next valid action.

- [iox](https://code.hybscloud.com/iox) separates byte progress from the decision to continue or wait.
- [kont](https://code.hybscloud.com/kont) holds an action that can resume at most once.
- [tempo](https://code.hybscloud.com/tempo) tracks which obligations remain after each event.
- [cove](https://code.hybscloud.com/cove) checks whether current conditions permit an action.
- [takt](https://code.hybscloud.com/takt) advances ready work on the owner’s event loop.
- [sess](https://code.hybscloud.com/sess) orders each participant’s sends, receives and local close.

For complex exchanges, use [Koto](https://code.hybscloud.com/Koto) as a reasoning language and intermediate representation.

## Verify

With Go 1.27+, run `go test -count=1 -timeout=120s -run '^ExampleConn_Send$' .` from the module root. The interrupted write of `hello` resumes at `llo`.

[Caller guide](agents/INDEX.md) · [Linux checks](agents/verification.md#native-bindings) · [Loopback echo](README.md#run-a-local-echo-server) · [Contributing](agents/AGENTS.md)
