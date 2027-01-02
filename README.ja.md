# zws

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zws.svg)](https://pkg.go.dev/code.hybscloud.com/zws)
[![CI](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zws/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zws)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

`zws` は、[urex](https://code.hybscloud.com/urex) を使う Go サービス向けの WebSocket 実装です。HTTP/2 の拡張 CONNECT と HTTP/1.1 の Upgrade で同じメッセージハンドラーを使えます。各セッションは、開いたときと同じイベントループで動作します。

HTTP/2 では [zh2](https://code.hybscloud.com/zh2) がストリームの多重化とフロー制御を担い、WebSocket ごとにストリームを 1 本使います。たとえばチャットクライアントは、WebSocket で新着メッセージを受け取りながら、同じ TCP 接続の別のストリームで履歴を取得できます。

HTTP/1.1 の Upgrade が成功すると、その TCP 接続は 1 つの WebSocket 専用になります。両方の方式で接続を受け付けるには、リスナーを 2 つ用意し、それぞれ独立した `urex` ランタイムと `io_uring` イベントループで動かします。

| パッケージ | 役割 | Go の例 |
|---|---|---|
| [`code.hybscloud.com/zws/urex`](urex) | HTTP/2 の拡張 CONNECT（[RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html#section-5)）でトンネルを開くクライアントと、要求を受け付けるサーバーの両方に対応します。 | [エコーサーバー](urex/example_test.go) |
| [`code.hybscloud.com/zws/upgrade`](upgrade) | HTTP/1.1 専用のリスナーで WebSocket への Upgrade リクエストだけを受け付けます（[RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.2)）。 | [Upgrade サーバー](upgrade/example_test.go) |
| [`code.hybscloud.com/zws`](agents/implementation.md#portable-core) | 順序が保証されたバイトストリーム上で、使用メモリに上限を設けて RFC 6455 を実装します。 | [フレームの読み書き](engine_example_test.go) |

どちらのアダプターも HTTP/3 には対応していません。圧縮などの WebSocket 拡張も利用できません。

## はじめに

両方のアダプターをインストールするには、利用する Go モジュールのディレクトリで次のコマンドを実行します。

```sh
go get code.hybscloud.com/zws/urex code.hybscloud.com/zws/upgrade
```

サーバーを起動せずにポータブルコアを試せます。Go 1.27 以降と [go.mod](go.mod) に記載された依存モジュールを用意し、リポジトリのルートで[部分書き込みの例](engine_example_test.go)を実行してください。

```sh
go test -timeout 120s -count=1 -v -run '^ExampleConn_Send$' .
```

ヘッダーと `hello` の先頭 2 バイトを書き込んだところで処理が止まっても、残りの `llo` から書き込みを再開できることを確認します。テストに成功すると `PASS` と表示されます。

どちらの [Linux アダプター](agents/implementation.md#linux-binding)を使う場合も、`io_uring` を有効にした Linux 6.18 以降が必要です。CI では [atomix の組み込み関数に対応した Go コンパイラ](.github/setup-go.sh)を使います。

### ローカルでエコーサーバーを起動する

リポジトリのルートで [HTTP/1.1 エコーサーバー](examples/echo/main_linux.go)を起動します。ループバックアドレスでのみ待ち受け、`Origin` ヘッダーのない `/chat` へのリクエストだけを受け付けます。

```sh
go run ./examples/echo
```

サーバーに `Listening on ws://127.0.0.1:8081/chat` と表示されたら、別のターミナルで Node.js 24 を使って次のクライアントを実行します。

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

クライアントには `hello`、続いて `Close 1000` が表示されます。5 秒以内に期待どおりの応答を受け取り、接続を正常に閉じた場合にのみ、クライアントは終了コード 0 を返します。サーバー側のターミナルで Ctrl+C を押してポート 8081 を解放します。

Go だけで動作を確認するには、`go test -timeout 120s -count=1 -v -run '^TestEcho$' ./examples/echo` を実行します。テストは空いているポートで専用のサーバーを起動し、成功すると `PASS` と表示します。

## HTTP/2 でエコーサービスを提供する

`wss://` を使う場合は、リバースプロキシで TLS を終端します。以下の例では、プロキシはポート 8080 に最初から平文の HTTP/2 で接続します。HTTP/1.1 の Upgrade リクエストはポート 8081 に転送します。

エコーサーバーは、Origin ヘッダーが `https://example.com` の `/chat` 宛てのリクエストを受け付けます。`echo` ハンドラーは 4 KiB 以下のテキストまたはバイナリメッセージを 1 件ずつ最後まで受信し、そのまま送り返します。返信時に送信キューが満杯なら、そのストリームでコード 1013 の終了ハンドシェイクを開始します。

[サンプルコード](urex/example_test.go)では `code.hybscloud.com/zh2/urex` を `h2urex`、`code.hybscloud.com/zws/urex` を `wsurex` という別名でインポートしています。次の 2 つのコードブロックを順につなげると、`func serveEcho(ctx context.Context, addr string) error` の本体になります。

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

`Accept` でパス、Origin、サービスに必要な認証情報を確認します。サブプロトコルを使わない場合は空文字列を返します。使う場合はクライアントが提示した名前のうち、1,024 バイト以内のものを 1 つ返します。このコールバックを省略すると、サーバーは WebSocket の接続要求をすべて拒否します。

`ws.Wrap` が返すオプションで HTTP/2 アダプターを作成し、`ws.Middleware(h2)` を一度だけ組み込みます。HTTP/2 ハンドラーも含まれているので、通常のリクエストは引き続き既存のコールバックに届きます。この例では登録バッファー用に 1 MiB を確保します。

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

`serveEcho(ctx, "127.0.0.1:8080")` でリスナーを起動すると、`urex.ListenAndServe` がイベントループを駆動します。

サーバーは HTTP/2 応答の送信を初めて保留した時点で `OpenTimeout` の計測を開始します。`Accept` の結果を保持し、再試行のたびに、また `OnOpen` を呼び出す直前にも、当初の期限に達していないかを確認します。

## HTTP/1.1 Upgrade を受け付ける

ブラウザーは HTTP/2 接続を確立する前に WebSocket の接続を要求することがあります。[Upgrade の例](upgrade/example_test.go)では、別のポートで同じエコーサービスを提供します。呼び出し側で先ほどと同じ内容の `echo` を定義し、リスナーを起動する関数に渡します。

`code.hybscloud.com/zws/upgrade` をインポートし、次のコードを `func serveUpgrade(ctx context.Context, addr string, echo zws.Options) error` の本体に使います。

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

`serveUpgrade(ctx, "127.0.0.1:8081", echo)` で 2 つ目のリスナーを起動します。プロキシからこのループバックアドレスに転送する際は、`Host: example.com` をそのまま渡してください。ハンドラーはホスト名、リクエストターゲット、Origin を確認します。

サーバーが `Accept` を呼び出すのは、検証を通過したリクエスト 1 件につき最大 1 回です。ハンドシェイクの期限に達していれば呼び出しません。リクエストの各フィールドは読み取り専用で、コールバックの実行中だけ有効です。

すぐに書き込めない場合、サーバーは作成済みの応答を保持します。再試行のたびに、トランスポートが送信を許可しているか、当初の期限に達していないかを確認します。

## 別のサービスに HTTP/2 トンネルを開く

HTTP/2 アダプターはクライアントとして WebSocket 接続を開始することもできます。`Core.Mask` には、フレームごとに予測できない新しいマスクキーをブロックせずに返す関数を指定します。`iox.ErrWouldBlock` を返した場合は、キーの供給元が準備でき次第イベントループを起こします。

ポート 8080 のエコーサーバーに接続するには、次のヘッダーを含む拡張 CONNECT リクエストを送信します。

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

サブプロトコルを提示する場合、クライアントはセッション枠を確保する前に `sec-websocket-protocol` の値の合計サイズを確認します。上限はフィールド間のコンマを含めて 1,024 バイトです。上限を超えると、空き枠がない場合でも `wsurex.ErrOpening` が返ります。

### トンネルの開設を要求する

`ws.Wrap` を呼ぶ前に `zh2.Options.OnReady` を設定します。HTTP/2 接続の準備ができ次第トンネルの開設を要求するには、このコールバック内で `ws.Open(conn, headers)` を呼びます。渡された接続を使えるのはコールバックの実行中だけです。

後で要求を送る場合や再試行に備える場合は、コールバックから戻る前に `endpoint, ok := h2.Endpoint(conn)` を実行します。`ok` が真なら、エンドポイントを保存しておき、後で同じイベントループから `ws.OpenEndpoint(endpoint, headers)` を呼びます。

- エラーが `nil` なら CONNECT はキューに入っています。ランタイムに組み込んだクライアントはこの時点で `OpenTimeout` の計測を開始し、応答を待ちます。その後の接続失敗は `OnOpenError` に通知されます。タイムアウトの場合は `zws.ErrDeadline` です。
- `iox.ErrWouldBlock` が返ったら、エンドポイントとヘッダーを保持します。イベントループが再開したら権限とアプリケーション側の期限を再確認し、コールバックの外で再試行します。
- `zh2.Options.Check` が `iox.ErrMore` を返したら、リクエストを保持します。送信が許可されたら、[クライアント側で再試行](agents/architecture.md#opening-a-tunnel)します。

セッション枠がすべて埋まっていた場合は、次に枠が空いたときに、設定しておいた `Core.Wake` が呼ばれます。1 回の通知が複数のリクエストに対応することがあり、枠の予約は行われません。HTTP/2 の状態やアプリケーションのポリシーが変わった場合は、それぞれの側から通知が必要です。

## 確立したセッションを使う

`OnOpen` を登録すると、コールバックで `Session` を受け取り、その場で最初のメッセージを送信できます。コールバックのタイミングは、接続方式と役割によって異なります。

| 役割 | `OnOpen` が呼ばれるタイミング |
|---|---|
| HTTP/2 サーバー | `zh2` が `200` 応答のヘッダーを送信キューに入れた時点。 |
| HTTP/2 クライアント | サーバーからの成功応答が検証を通過した時点。 |
| HTTP/1.1 サーバー | ローカルで `101` 応答の書き込みに成功し、トランスポートが応答バッファーを解放した時点。 |

後でコマンドを送るときは、保存しておいたセッションハンドルを同じイベントループで使います。コアは必要なときにだけ `Session.Core()` で借用します。セッション終了後に古いハンドルでコマンドを発行すると、別のセッションがコアを再利用していても `zws.ErrStale` が返ります。

`Session.Subprotocol()` は選択された名前を読み取り専用のバイト列として返します。セッション終了後も使う場合はコピーしておきます。サブプロトコルを選択しなかった場合やセッションが終了した場合は `nil` が返ります。

### メッセージを送信する

エコーハンドラーは `m.Payload` をそのまま `Send` に渡します。呼び出しが成功した時点でデータのコピーは済んでいます。再試行などで後からデータを使う場合は、`OnMessage` から戻る前に自分でコピーしておきます。

`Session.Send` と `Ping` は、成功するとコマンドをキューに入れ、ローカルの書き込みを追跡するチケットを返します。エラーが返った場合、コマンドはキューに入っていません。

| 呼び出し結果 | 次の操作 |
|---|---|
| エラーが `nil` | `Result.Released` はすでに真なので、送信元のバッファーはすぐに再利用できます。再送するとコマンドが重複します。 |
| `iox.ErrWouldBlock` | データを保持し、送信できる状態になったら再試行します。キューが満杯の場合は、[完了済みのチケットを返却する](engine_example_test.go)と空きができます。 |
| `iox.ErrMore` | この値を返したコールバックの規約に従って再試行します。 |
| `zws.ErrClosed` | このセッションでの再試行をやめます。終了ハンドシェイク中も `Session.Valid()` が真を返すことがあります。 |
| その他のエラー | 原因に対処してから再試行するかどうかを決めます。 |

### ローカル書き込みの進捗を確認する

`Ticket.Observe` で進捗を確認します。`Result.Written` は書き込んだペイロードのバイト数です。`Result.WireWritten` には WebSocket ヘッダーとマスクキー（使用時）のバイト数も含まれます。どちらもエラーと同時に報告された書き込み量を含みます。

`Result.Done` が真になったら、キャンセルされた場合も `Result.Err` を確認し、`Ticket.Return` を一度だけ呼びます。返却するとコマンド枠が空き、チケットのコピーもすべて無効になります。エコーサーバーでは `OnComplete` で返却します。

トランスポートがフレームを保持していると、`OnClose` の後に `OnComplete` が実行されることがあります。たとえば [ExampleTicket_Observe](engine_example_test.go) では、期限切れで接続が閉じた後に書き込みエラーが報告されます。チケットには、そのエラーと、ペイロードの 2 バイトを含む計 4 バイトを書き込んだことが記録されています。

### 応答をリクエストに対応付ける

クライアントは、ローカルの書き込み完了通知よりも先にサーバーからの応答を受け取ることがあります。[編集リクエストの例](urex/example_session_test.go)では、1 つの WebSocket で 2 回の編集を依頼します。各編集はリクエストと応答を対応付ける `sess` のプロトコルに従います。サーバーはリクエスト 17 にリビジョン 10、リクエスト 18 にリビジョン 15 を返します。

`takt.Step` で各やり取りを送信操作まで進めます。送信を試みるたびに、クライアントは `cove` を使って次のやり取りを開始できるか、送信権限があるかを確認します。キューが満杯なら、`kont` の中断状態、送信データ、期限を保持します。`Send` が成功すると、チケットとリクエスト ID を記録してから、中断した処理を一度だけ再開します。

`tempo.Both` でローカルの書き込みと対応する応答を個別に追跡します。この例ではクライアントのコマンド枠は 1 つです。2 件目の編集を依頼するには、1 件目のチケットを返却し、対応する応答を処理する必要があります。

[タイミングのテスト](urex/session_turn_test.go)では、クライアントは時刻 10 で待機を打ち切りますが、時刻 20 より前に届いた応答は引き続きリクエスト ID で照合します。時刻 12 に応答が届くと、次の編集に進めます。1 件目の待機結果はタイムアウトのままです。

## セッションを閉じる

イベントループの実行中に `Session.Close` を呼びます。[ランタイムを直接駆動する](agents/architecture.md#service-and-retirement)場合は、終了処理中も `Poll` を続けます。正常終了には、双方が Close フレームを交換し、ストリームが両方向とも終了する必要があります。セッション枠を再利用できるよう、完了したチケットはすべて返却します。

`OpenTimeout` と `CloseTimeout` の既定値はそれぞれ 5 秒です。終了処理がタイムアウトすると、HTTP/2 では該当ストリームだけをリセットし、HTTP/1.1 から切り替えた場合は接続全体を閉じます。

サーバーのコンテキストをキャンセルすると、ランタイムの停止処理が始まります。`urex.ListenAndServe` が `*urex.ShutdownError` を返した場合は、そのエラーに含まれるランタイムに対して同じ goroutine から `Runtime.Shutdown` を再度呼びます。

## ポータブルコアを駆動する

どちらの Linux アダプターも `Conn` を駆動します。独自のトランスポートを使う場合は、ハンドシェイクを完了してからコアにバイト列を渡します。接続、出力、チケットの各操作は直列に実行してください。

### メッセージを読み取る

この[例](engine_example_test.go)では、最初の読み取りがマスクキーの途中で終わります。`Input` は元のバイト列を変更せず、読み取りをまたいでマスク位置を保持します。各フレームの先頭で位置はゼロに戻ります。2 回目の読み取りでメッセージが完成し、`hi` と表示されます。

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

エラーを処理する前に、`Input` が返したバイト数だけ入力の先頭を進めます。`iox.ErrMore` なら残りのバイト列を再度コアに渡し、`iox.ErrWouldBlock` なら次の入力を待ちます。トランスポートから EOF が通知され、最後のバイトまで処理したら `InputEnd` を呼びます。

`AssemblyBytes` が正の値なら、`OnMessage` に検証済みのメッセージ全体が届きます。ゼロの場合、`OnChunk` にデータが順次届きます。後続のデータが検証に失敗することもあるため、`End` を確認してからメッセージ全体を処理します。どちらの場合も、受け取ったデータはコールバックの実行中だけ有効です。

### 部分書き込みを再開する

`Send` の後に `NextOutput` で次の出力を取得します。トランスポートが出力を引き受けたら `Accept` を呼びます。トランスポートがバイト列を使い終えたら、今回実際に書き込んだバイト数とエラーを `Advance` に渡します。

[`ExampleConn_Send`](engine_example_test.go) では、トランスポートが 2 バイトのヘッダーと `hello` の先頭の `he` を書き込んだところで、書き込みが一時停止します。チケットには、書き込んだ計 4 バイトのうち 2 バイトがペイロードだと記録されます。再び書き込めるようになると、同じ出力の `Output.Bytes()` は残りの `llo` だけを返します。

`Advance` に `iox.ErrWouldBlock` または `iox.ErrMore` を渡すと、最後のバイトを書き込んだ後も出力は有効です。トランスポートから書き込みの確定結果を受け取った場合は、代わりに `Settle(n, err)` を使います。nil 以外のエラーはすべて書き込みの失敗として確定します。

Close の送信後も、相手から Close を受け取るまでは Pong を送信できる状態を保ちます。`Output.End()` が真なら、出力が空でもストリームの送信側を終了します。空の場合はトランスポートが EOF を確認した後に `Advance(0, nil)` を呼び出します。

## 関連資料

[仕様](spec/README.md) · [利用ガイド](agents/INDEX.md) · [検証](agents/verification.md) · [ベンチマーク](BENCHMARKS.md)

## ライセンス

MIT. ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com).
