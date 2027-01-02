# zws

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zws.svg)](https://pkg.go.dev/code.hybscloud.com/zws)
[![CI](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zws/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zws)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zws` 为基于 [urex](https://code.hybscloud.com/urex) 的 Go 服务提供 WebSocket 支持。通过 HTTP/2 扩展 CONNECT 或 HTTP/1.1 Upgrade 建立的会话可以共用同一个消息处理函数。每个会话始终在建立它的事件循环中运行。

在 HTTP/2 中，[zh2](https://code.hybscloud.com/zh2) 负责多路复用和流量控制，每个 WebSocket 使用一条流。例如，聊天客户端可以通过 WebSocket 接收新消息，同时在同一条 TCP 连接的另一条流上获取聊天记录。

HTTP/1.1 Upgrade 成功后，整条 TCP 连接由一个 WebSocket 独占。要同时支持两种握手方式，请分别启动两个监听器，每个监听器使用独立的 `urex` 运行时和 `io_uring` 事件循环。

| 包 | 职责 | Go 示例 |
|---|---|---|
| [`code.hybscloud.com/zws/urex`](urex) | 通过扩展 CONNECT（[RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html#section-5)）发起或接受 HTTP/2 隧道请求。 | [回显服务](urex/example_test.go) |
| [`code.hybscloud.com/zws/upgrade`](upgrade) | HTTP/1.1 专用监听器只接受 WebSocket Upgrade 请求（[RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.2)）。 | [Upgrade 服务](upgrade/example_test.go) |
| [`code.hybscloud.com/zws`](agents/implementation.md#portable-core) | 在有序字节流上实现 RFC 6455，内存用量有明确上限。 | [帧的读写](engine_example_test.go) |

两种适配层均不支持 HTTP/3，也不支持压缩等 WebSocket 扩展。

## 快速上手

要安装两种适配层，请在自己的 Go 模块中运行以下命令。

```sh
go get code.hybscloud.com/zws/urex code.hybscloud.com/zws/upgrade
```

无需启动服务器即可试用可移植核心。准备好 Go 1.27 或更高版本和 [go.mod](go.mod) 中列出的依赖后，在仓库根目录运行[部分写入示例](engine_example_test.go)。

```sh
go test -timeout 120s -count=1 -v -run '^ExampleConn_Send$' .
```

示例模拟写完帧头和 `hello` 的前两个字节后暂时无法继续写入的情况。测试会检查下次写入是否从剩余的 `llo` 开始，通过时显示 `PASS`。

两种[原生适配层](agents/implementation.md#linux-binding)都需要启用 `io_uring` 的 Linux 6.18 或更高版本。CI 使用[支持 atomix 内建函数的 Go 编译器](.github/setup-go.sh)。

### 在本机运行回显服务器

在仓库根目录启动 [HTTP/1.1 回显服务器](examples/echo/main_linux.go)。它只监听回环地址，只接受发往 `/chat` 且不带 `Origin` 请求头的请求。

```sh
go run ./examples/echo
```

当服务器输出 `Listening on ws://127.0.0.1:8081/chat` 时，在另一个终端中使用 Node.js 24 运行以下客户端。

```sh
node -e '
const ws = new WebSocket("ws://127.0.0.1:8081/chat")
const timer = setTimeout(() => { throw new Error("Echo timed out") }, 5000)
let echoed = false
ws.onopen = () => ws.send("hello")
ws.onmessage = ({ data }) => {
  if (data !== "hello") throw new Error("Unexpected echo")
  echoed = true
  console.log(data)
  ws.close(1000)
}
ws.onclose = ({ code, wasClean }) => {
  clearTimeout(timer)
  console.log("Close", code)
  if (!echoed || code !== 1000 || !wasClean) process.exitCode = 1
}
'
```

客户端依次输出 `hello` 和 `Close 1000`。只有在五秒内收到预期的回显并正常关闭连接，客户端才会以状态码 0 退出。在服务器所在的终端按 Ctrl+C 释放 8081 端口。

如果只用 Go 验证收发过程，请运行 `go test -timeout 120s -count=1 -v -run '^TestEcho$' ./examples/echo`。测试会在空闲端口启动自己的服务器，成功后输出 `PASS`。

## 通过 HTTP/2 提供回显服务

使用 `wss://` 时，请在反向代理上终止 TLS。下文示例中，代理直接以明文 HTTP/2 连接 8080 端口，无需协商协议，并将 HTTP/1.1 Upgrade 请求转发到 8081 端口。

回显服务器接受路径为 `/chat` 且 Origin 头为 `https://example.com` 的请求。`echo` 处理函数原样发回每条完整的文本或二进制消息，单条消息上限为 4 KiB。若回复时发送队列已满，处理函数会在该流上以状态码 1013 发起关闭握手。

[完整示例](urex/example_test.go)将 `code.hybscloud.com/zh2/urex` 导入为 `h2urex`，将 `code.hybscloud.com/zws/urex` 导入为 `wsurex`。以下两段代码共同构成 `func serveEcho(ctx context.Context, addr string) error` 的函数体。

```go
echo := zws.Options{
	MaxMessage:    4096,
	AssemblyBytes: 4096,
	OnMessage: func(c *zws.Conn, m zws.Message) {
		if c.Phase() != zws.WsPhaseOpen {
			return
		}
		_, err := c.Send(m.Opcode, m.Payload)
		if iox.IsWouldBlock(err) {
			err = c.Close(zws.CloseTryAgainLater, nil, time.Time{})
		}
		if err != nil {
			c.Abort(err)
		}
	},
	OnComplete: func(t zws.Ticket) {
		if err := t.Return(); err != nil {
			panic(err)
		}
	},
}
ws, err := wsurex.New(wsurex.Options{
	Core: echo,
	Accept: func(_ zh2.StreamRef, headers []zh2.Header) (string, error) {
		path, origin := "", ""
		for _, h := range headers {
			switch h.Name {
			case ":path":
				path = h.Value
			case "origin":
				origin = h.Value
			}
		}
		if path != "/chat" || origin != "https://example.com" {
			return "", wsurex.ErrOpening
		}
		return "", nil
	},
})
if err != nil {
	return err
}
```

在 `Accept` 中检查路径、Origin 和服务要求的身份凭据。若不使用子协议，返回空字符串即可。若要选择子协议，请返回客户端提供的一个名称，长度不超过 1,024 字节。若未设置此回调，服务器会拒绝所有 WebSocket 握手请求。

用 `ws.Wrap` 返回的选项创建 HTTP/2 适配层。`ws.Middleware(h2)` 已包含 HTTP/2 处理程序，只需挂载一次。普通 HTTP 请求仍由原有回调处理。示例为注册缓冲区预留了 1 MiB 内存。

```go
h2opts, err := ws.Wrap(zh2.Options{})
if err != nil {
	return err
}
h2, err := h2urex.New(h2urex.Options{Core: h2opts})
if err != nil {
	return err
}
cfg, err := h2.Configure(urex.DefaultRuntimeOptions())
if err != nil {
	return err
}
cfg.Options = append(cfg.Options, func(o *uring.Options) { o.LockedBufferMem = 1 << 20 })
handler := ws.Middleware(h2)(urex.NoopHandler{})
return urex.ListenAndServe(ctx, "tcp4", addr, handler, cfg)
```

调用 `serveEcho(ctx, "127.0.0.1:8080")` 启动监听器，由 `urex.ListenAndServe` 驱动事件循环。

HTTP/2 响应首次发送受阻时，服务器启动 `OpenTimeout` 计时器。服务器会保留 `Accept` 的决定，并在每次重试前和调用 `OnOpen` 前检查最初设定的截止时间。

## 接受 HTTP/1.1 Upgrade 请求

浏览器可能在建立 HTTP/2 连接之前就发起 WebSocket 握手。[Upgrade 示例](upgrade/example_test.go)在另一个端口提供相同的回显服务。请在调用方按上例定义 `echo`，再将它传给监听函数。

导入 `code.hybscloud.com/zws/upgrade`，将以下代码作为 `func serveUpgrade(ctx context.Context, addr string, echo zws.Options) error` 的函数体。

```go
ws, err := upgrade.New(upgrade.Options{
	Core: echo,
	Accept: func(_ urex.Endpoint, r upgrade.Request) (string, error) {
		if string(r.Host) != "example.com" || string(r.Target) != "/chat" ||
			string(r.Origin) != "https://example.com" {
			return "", upgrade.ErrOpening
		}
		return "", nil
	},
})
if err != nil {
	return err
}
cfg, err := ws.Configure(urex.DefaultRuntimeOptions())
if err != nil {
	return err
}
cfg.Options = append(cfg.Options, func(o *uring.Options) { o.LockedBufferMem = 1 << 20 })
handler := ws.Middleware()(urex.NoopHandler{})
return urex.ListenAndServe(ctx, "tcp4", addr, handler, cfg)
```

调用 `serveUpgrade(ctx, "127.0.0.1:8081", echo)` 启动第二个监听器。代理向这个回环地址转发请求时应保留 `Host: example.com`。处理函数会检查主机名、请求目标和 Origin。

对于每个通过协议校验的请求，服务器最多调用一次 `Accept`。如果握手已超时，服务器会跳过这次调用。请求字段是只读的，且仅在回调期间有效。

如果暂时无法写入，服务器会保留已生成的响应。每次重试前，服务器都会重新检查传输层是否允许发送，以及是否已到最初设定的截止时间。

## 向其他服务发起 HTTP/2 隧道请求

HTTP/2 适配层也可以作为客户端发起 WebSocket 连接。请通过非阻塞的 `Core.Mask` 函数为每帧提供新的、不可预测的掩码密钥。若函数返回 `iox.ErrWouldBlock`，密钥提供方须在密钥可用时唤醒事件循环。

要连接到端口 8080 上的回显服务器，请在扩展 CONNECT 请求中发送以下请求头。

```go
headers := []zh2.Header{
	{Name: ":method", Value: "CONNECT"},
	{Name: ":protocol", Value: "websocket"},
	{Name: ":scheme", Value: "http"},
	{Name: ":authority", Value: "127.0.0.1:8080"},
	{Name: ":path", Value: "/chat"},
	{Name: "sec-websocket-version", Value: "13"},
	{Name: "origin", Value: "https://example.com"},
}
```

如果客户端提供了子协议，适配层会在预留会话槽位前检查所有 `sec-websocket-protocol` 字段值的总长度。上限为 1,024 字节，相邻字段之间的一个逗号也计入总长度。超出上限时，即使没有空闲槽位，调用也会返回 `wsurex.ErrOpening`。

### 请求建立隧道

调用 `ws.Wrap` 前，先设置 `zh2.Options.OnReady`。若要在 HTTP/2 连接就绪时立即请求建立隧道，请在回调中调用 `ws.Open(conn, headers)`。传入的连接仅在回调期间可用。

若要推迟或重试请求，请在回调返回前执行 `endpoint, ok := h2.Endpoint(conn)`。若 `ok` 为真，保存该端点，稍后在同一事件循环中调用 `ws.OpenEndpoint(endpoint, headers)`。

- 错误为 `nil` 表示 CONNECT 已入队。挂载到运行时的客户端此时启动 `OpenTimeout` 并等待响应。若后续握手失败，`OnOpenError` 会报告原因，超时则报告 `zws.ErrDeadline`。
- 若返回 `iox.ErrWouldBlock`，请保留端点和请求头。事件循环被唤醒后，先重新检查权限和应用设定的截止时间，然后在回调外重试。
- 若 `zh2.Options.Check` 返回 `iox.ErrMore`，请保留请求。待策略允许后，由[客户端主动重试](agents/architecture.md#opening-a-tunnel)。

若请求因会话槽位不足而暂时无法提交，下次释放槽位时会调用已配置的 `Core.Wake`。一次唤醒可对应多个请求，不会为任何请求预留槽位。HTTP/2 层和应用策略发生变化时，需要分别发出唤醒信号。

## 使用已建立的会话

注册 `OnOpen` 后，就可以在回调中取得 `Session` 并发送第一条消息。回调时机取决于握手方式和本端角色。

| 角色 | 调用 `OnOpen` 的时机 |
|---|---|
| HTTP/2 服务端 | `zh2` 已将 `200` 响应头放入发送队列。 |
| HTTP/2 客户端 | 服务器返回成功响应，且响应已通过校验。 |
| HTTP/1.1 服务端 | 本地已成功写入 `101` 响应，且传输层已释放响应缓冲区。 |

请保存会话句柄，后续在同一事件循环中用它提交命令。需要访问协议核心时，通过 `Session.Core()` 临时借用。会话结束后，即使新会话复用了同一个核心，旧句柄上的命令仍会返回 `zws.ErrStale`。

`Session.Subprotocol()` 返回只读的子协议名。若要在会话结束后继续使用，请提前复制。若未选择子协议或会话已结束，该方法返回 `nil`。

### 发送消息

回显处理函数可以直接将 `m.Payload` 传给 `Send`，因为发送成功入队时数据已经复制完毕。若稍后还要使用这些数据，例如重试发送，请在 `OnMessage` 返回前自行复制。

`Session.Send` 或 `Ping` 成功时，命令入队，调用方获得一张用于跟踪本地写入的凭证。若调用返回错误，命令不会入队。

| 调用结果 | 后续操作 |
|---|---|
| 错误为 `nil` | `Result.Released` 已为真，可以立即复用自己的缓冲区。此时重试会重复提交命令。 |
| `iox.ErrWouldBlock` | 保留载荷，等阻塞原因消除后重试。如果队列已满，[归还一张已完成的凭证](engine_example_test.go)即可腾出一个槽位。 |
| `iox.ErrMore` | 按照返回此信号的回调所约定的方式重试。 |
| `zws.ErrClosed` | 停止在此会话上重试。关闭握手期间，`Session.Valid()` 仍可能返回真。 |
| 其他错误 | 先处理错误原因，再决定是否重试。 |

### 跟踪本地写入进度

用 `Ticket.Observe` 查看写入进度。`Result.Written` 统计已写入的载荷字节数。`Result.WireWritten` 还计入帧头和掩码密钥（如有）。两项统计都包含与错误一同报告的写入量。

`Result.Done` 为真后，请检查 `Result.Err` 并调用 `Ticket.Return`。每张凭证都必须归还且只归还一次，即使操作已取消也不例外。归还后，命令槽位释放，凭证的所有副本同时失效。回显服务器在 `OnComplete` 中归还凭证。

如果传输层仍持有某一帧，`OnComplete` 可能在 `OnClose` 之后才执行。例如，在 [ExampleTicket_Observe](engine_example_test.go) 中，连接先因超时而关闭，传输层随后才报告写入错误。凭证记录了该错误以及已写入的四个字节，其中两个是载荷。

### 按请求 ID 匹配应答

客户端可能先收到服务器的应答，随后才收到本地写入完成通知。[编辑示例](urex/example_session_test.go)通过同一个 WebSocket 发送两次修改，每次都遵循将请求与应答配对的 `sess` 协议。服务器对请求 17 返回修订号 10，对请求 18 返回修订号 15。

`takt.Step` 将每次交互推进到发送操作。每次尝试前，客户端都用 `cove` 检查能否开始新一轮交互以及是否有发送权限。若队列已满，客户端会保留原来的 `kont` 挂起点、待发送的数据和截止时间。`Send` 成功后，客户端先记录凭证和请求 ID，再恢复挂起的计算。每个挂起点只恢复一次。

`tempo.Both` 分别跟踪本地写入和匹配的应答。示例中的客户端只有一个命令槽位。发送第二次修改前，必须先归还第一条命令的凭证并处理对应的应答。

在一项[时序测试](urex/session_turn_test.go)中，客户端在时刻 10 停止等待，但在时刻 20 之前仍可按请求 ID 匹配应答。应答在时刻 12 到达，客户端可以继续发送下一次修改。第一次请求的等待结果仍为超时。

## 关闭会话

请在事件循环仍在运行时调用 `Session.Close`。若[直接驱动运行时](agents/architecture.md#service-and-retirement)，请在关闭握手期间继续调用 `Poll`。正常关闭要求双方交换 Close 帧，并结束流的两个方向。归还所有已完成的凭证后，适配层才能复用会话槽位。

`OpenTimeout` 和 `CloseTimeout` 的默认值均为 5 秒。关闭超时时，HTTP/2 只重置相关的流，通过 HTTP/1.1 升级的连接则会完全关闭。

取消服务器上下文会启动运行时关闭流程。若 `urex.ListenAndServe` 返回 `*urex.ShutdownError`，请在同一 goroutine 中对错误携带的运行时重试 `Runtime.Shutdown`。

## 驱动可移植核心

两种 Linux 适配层都会驱动 `Conn`。如果自行实现传输层，请先完成握手，再向核心传入字节。对连接、输出和凭证的操作必须串行执行。

### 读取消息

在这个[示例](engine_example_test.go)中，第一次读取只读到掩码密钥的一半。`Input` 保持原始字节不变，在多次读取之间跟踪掩码位置，每帧都从位置零开始。第二次读取后，消息接收完毕，示例打印 `hi`。

```go
c, err := zws.NewConn(zws.ServerRole, zws.Options{
	AssemblyBytes: 4096,
	OnMessage: func(_ *zws.Conn, m zws.Message) {
		fmt.Println(string(m.Payload))
	},
})
if err != nil {
	panic(err)
}
for _, input := range [][]byte{
	{0x81, 0x82, 1, 2},
	{3, 4, 'h' ^ 1, 'i' ^ 2},
} {
	for len(input) > 0 {
		n, err := c.Input(input, 1)
		input = input[n:]
		if err == iox.ErrWouldBlock {
			break
		}
		if err != nil && err != iox.ErrMore {
			panic(err)
		}
	}
}
```

先按 `Input` 返回的字节数跳过已处理的部分，再处理错误。若返回 `iox.ErrMore`，请把剩余字节再次传给核心。若返回 `iox.ErrWouldBlock`，则等待更多输入。传输层报告 EOF 且最后一批字节已处理完毕后，调用 `InputEnd`。

`AssemblyBytes` 大于零时，`OnMessage` 接收经过校验的完整消息。设为零时，`OnChunk` 逐块接收数据。后续数据仍有可能校验失败，因此请等到 `End` 再按完整消息处理。两种模式下，数据都只在回调期间有效。

### 继续未完成的写入

调用 `Send` 后，用 `NextOutput` 获取下一项输出。传输层接收该输出时调用 `Accept`。待传输层不再使用这些字节后，将本次实际写入的总字节数（含帧头）和错误传给 `Advance`。

在 [`ExampleConn_Send`](engine_example_test.go) 中，传输层写完两字节帧头和 `hello` 中的 `he` 后暂时无法继续写入。凭证记录已写入四个字节，其中两个是载荷。恢复可写时，原输出的 `Output.Bytes()` 只返回剩余的 `llo`。

向 `Advance` 传入 `iox.ErrWouldBlock` 或 `iox.ErrMore` 时，即使最后一个字节已经写完，输出仍然有效。如果传输层已返回写入的最终结果，请改用 `Settle(n, err)`。它会将任何非空错误视为写入失败。

发送 Close 后，在收到对端的 Close 前，仍要允许发送 Pong。若 `Output.End()` 为真，即使输出为空也要结束本地发送方向。对于空输出，待传输层确认 EOF 后调用 `Advance(0, nil)`。

## 延伸阅读

[规范](spec/README.md) · [调用指南](agents/INDEX.md) · [验证](agents/verification.md) · [基准测试](BENCHMARKS.md)

## 许可证

MIT. ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com).
