# zws guide

## Choose a transport

| Starting point | Use | Example |
|---|---|---|
| Existing HTTP/2 service or client | [Extended CONNECT](architecture.md#http2-extended-connect) on one stream alongside ordinary HTTP traffic | [Echo server](../urex/example_test.go) · [Open a tunnel](../README.md#open-an-http2-tunnel-to-another-service) |
| Incoming HTTP/1.1 WebSocket requests | [Upgrade](architecture.md#http11-upgrade) on a dedicated listener | [Local echo server](../examples/echo/main_linux.go) · [Behind a proxy](../upgrade/example_test.go) |
| Established ordered byte stream | [`zws.Conn`](constraints.md) with explicit input, output and EOF | [Split input and partial writes](../engine_example_test.go) |
| Synchronous frame writer | [`WsConn` and `WriteFunc`](implementation.md#synchronous-adapter) | [Writer and receive tests](../conn_test.go) |

For `wss://`, terminate TLS upstream and route HTTP/2 and HTTP/1.1 to separate cleartext listeners. Neither binding negotiates compression or handles HTTP/3.

## Build a service

| Decision | Guide |
|---|---|
| Receive complete messages or stream chunks | [Size buffers and choose callbacks](constraints.md#receive-messages) |
| Authorize an opening and select a subprotocol | [Opening rules](protocol.md#opening) |
| Keep a session across callbacks | [Session lifetime](architecture.md#service-and-retirement) |
| Retry a send or return a ticket | [Admission and completion](architecture.md#send-tickets) |
| Match a peer reply before or after the write completes | [Two edits on one session](architecture.md#application-exchanges) |
| Drive HTTP/2 without mounted middleware | [Schedule the next turn](architecture.md#manual-service) |
| Handle GOAWAY with a pending CONNECT | [Drain and shutdown](architecture.md#drain-and-shutdown) |
| Finish a close handshake | [Close and EOF](protocol.md#closing) |
| Replace an earlier development server | [Migration](implementation.md#migration) |

## Contribute

[Contributor guide](AGENTS.md) · [Source map](implementation.md) · [Wire specification](../spec/README.md) · [Verification](verification.md) · [Benchmarks](../BENCHMARKS.md)
