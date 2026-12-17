# zws guide

| Task | Read |
|---|---|
| Understand contracts and lifetimes | [Constraints](constraints.md), [protocol](protocol.md) |
| Follow a send through connection close | [Send tickets](architecture.md#send-tickets), [runnable example](../engine_example_test.go) |
| Drive HTTP/2 without the mounted runtime | [Manual service](architecture.md#manual-service), [driver tests](../urex/driver_test.go) |
| Track a local write and its peer reply | [Application exchanges](architecture.md#application-exchanges), [typed edit](../urex/example_session_test.go) |
| Change the portable core | [Portable source map](implementation.md#portable-core), [code rules](code-rules.md) |
| Change CONNECT negotiation, session routing or driver service | [Binding source map](implementation.md#linux-binding) |
| Assemble native middleware on an HTTP/2 owner | [Assembly guide](architecture.md), [compiled example](../urex/example_test.go) |
| Accept HTTP/1.1 WebSocket Upgrade | [Direct listener](architecture.md#http11-upgrade), [example](../upgrade/example_test.go), [request grammar](../upgrade/internal/handshake/opening.go) |
| Check frame encoding, decoding and errors | [Wire specification and fixtures](../spec/README.md), [Go vector tests](../vectors_test.go) |
| Verify behavior, runtime execution or cost | [Verification](verification.md), [benchmarks](../BENCHMARKS.md) |
| Maintain or migrate the package | [Migration](implementation.md#migration), [instructions](instructions.md), [workflow](workflow.md) |
| Check supported profiles | [Current state](notes/current-state.md) |

[Entrypoint](AGENTS.md) · [Notes](notes/INDEX.md) · [README](../README.md)
