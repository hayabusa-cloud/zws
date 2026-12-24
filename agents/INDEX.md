# zws caller guide

## Choose a transport

| What you have | Who drives I/O | Example | Check |
|---|---|---|---|
| HTTP/2 service or client | [zws/urex](architecture.md#http2-extended-connect) shares the HTTP/2 owner with ordinary streams. | [Accept](../urex/example_test.go) · [Open](../README.md#open-an-http2-tunnel-to-another-service) | [Open and reconnect](verification.md#http2-tunnels) |
| HTTP/1.1 Upgrade requests | [zws/upgrade](architecture.md#http11-upgrade) takes over each connection on a dedicated listener. | [Local echo](../examples/echo/main_linux.go) · [Behind a proxy](../upgrade/example_test.go) | [Echo and close](verification.md#http11-upgrade) |
| Established ordered byte stream | [Your transport](constraints.md) feeds `zws.Conn` and reports write progress and EOF. | [Split input and partial writes](../engine_example_test.go) | [Progress and reuse](verification.md#portable-core) |
| Synchronous frame writer | [`WsConn`](implementation.md#synchronous-adapter) calls your `WriteFunc` for a whole frame. | [Writer and receive tests](../conn_test.go) | [Blocked writes](verification.md#synchronous-writer) |

For `wss://`, terminate TLS upstream and route HTTP/2 and HTTP/1.1 to separate cleartext listeners. Neither binding negotiates compression or handles HTTP/3.

## Build a service

| Decision | Guide |
|---|---|
| Authorize an opening and select a subprotocol | [Opening rules](protocol.md#opening) |
| Receive complete messages or stream chunks | [Size buffers and choose callbacks](constraints.md#receive-messages) |
| Keep a session across callbacks | [Session lifetime](architecture.md#service-and-retirement) |
| Retry a send or return a ticket | [Admission and completion](architecture.md#send-tickets) |
| Match a reply before or after the write completes | [Two edits on one session](architecture.md#application-exchanges) · [Check both orders](verification.md#request-and-reply) |
| Retry a blocked CONNECT | [Keep the endpoint and arrange a wake](architecture.md#opening-a-tunnel) |
| Drive HTTP/2 without mounted middleware | [Schedule the next turn](architecture.md#manual-service) |
| Handle GOAWAY with a pending CONNECT | [Drain and shutdown](architecture.md#drain-and-shutdown) |
| Finish a close handshake | [Close and EOF](protocol.md#closing) |
| Replace an earlier development server | [Migration](implementation.md#migration) |

## Contribute

[Contributor guide](AGENTS.md) · [Source map](implementation.md) · [Wire specification](../spec/README.md) · [Contributor checks](verification.md#contributor-checks) · [Benchmarks](../BENCHMARKS.md)
