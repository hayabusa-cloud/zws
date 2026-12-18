# zws guide

## Build a service

| Task | Read |
|---|---|
| Choose a listener | [Supported profiles](notes/current-state.md), [opening and session lifetimes](architecture.md) |
| Mount HTTP/2 tunnels on an existing owner | [Extended CONNECT](architecture.md#http2-extended-connect), [example](../urex/example_test.go) |
| Accept HTTP/1.1 WebSocket Upgrade | [Dedicated listener](architecture.md#http11-upgrade), [example](../upgrade/example_test.go) |
| Understand contracts and lifetimes | [Constraints](constraints.md), [protocol](protocol.md) |
| Follow a send through connection close | [Send tickets](architecture.md#send-tickets), [runnable example](../engine_example_test.go) |
| Drive HTTP/2 without the mounted runtime | [Manual service](architecture.md#manual-service), [driver tests](../urex/driver_test.go) |
| Handle a pending CONNECT during GOAWAY | [Opening outcomes and retries](architecture.md#drain-and-shutdown) |
| Match a reply and return the send ticket | [Application exchanges](architecture.md#application-exchanges), [typed edit](../urex/example_session_test.go), [both event orders](../urex/session_exchange_test.go) |
| Migrate an earlier server | [Migration](implementation.md#migration) |

## Contribute

| Task | Read |
|---|---|
| Change the portable core | [Portable source map](implementation.md#portable-core), [code rules](code-rules.md) |
| Change CONNECT negotiation, session routing or driver service | [Binding source map](implementation.md#linux-binding) |
| Change Upgrade negotiation | [Direct server](implementation.md#direct-server), [request grammar](../upgrade/internal/handshake/opening.go) |
| Check frame encoding, decoding and errors | [Wire specification and fixtures](../spec/README.md), [Go vector tests](../vectors_test.go) |
| Verify behavior, runtime execution or cost | [Verification](verification.md), [benchmarks](../BENCHMARKS.md) |
| Maintain the package | [Instructions](instructions.md), [workflow](workflow.md) |

[Entrypoint](AGENTS.md) · [Notes](notes/INDEX.md) · [README](../README.md)
