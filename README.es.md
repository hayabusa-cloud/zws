# zws

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zws.svg)](https://pkg.go.dev/code.hybscloud.com/zws)
[![CI](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zws/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zws)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

Con `zws`, un servicio Go basado en [urex](https://code.hybscloud.com/urex) puede usar el mismo manejador de mensajes WebSocket para CONNECT extendido de HTTP/2 y Upgrade de HTTP/1.1. Cada sesión permanece en el bucle de eventos que la abrió.

En HTTP/2, [zh2](https://code.hybscloud.com/zh2) gestiona la multiplexación y el control de flujo. Cada WebSocket ocupa un flujo. Por ejemplo, un cliente de chat puede recibir mensajes por WebSocket mientras consulta el historial en otro flujo de la misma conexión TCP.

Tras aceptar una solicitud de Upgrade de HTTP/1.1, el servidor dedica toda la conexión TCP a un solo WebSocket. Para admitir ambos protocolos, configure dos puertos de escucha, cada uno con su propia instancia de `urex` y su propio bucle de eventos de `io_uring`.

| Paquete | Función | Ejemplo en Go |
|---|---|---|
| [`code.hybscloud.com/zws/urex`](urex) | Abre y acepta túneles mediante CONNECT extendido de HTTP/2 ([RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html#section-5)). | [Servidor de eco](urex/example_test.go) |
| [`code.hybscloud.com/zws/upgrade`](upgrade) | Acepta únicamente solicitudes de Upgrade a WebSocket en un puerto HTTP/1.1 dedicado ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.2)). | [Servidor Upgrade](upgrade/example_test.go) |
| [`code.hybscloud.com/zws`](agents/implementation.md#portable-core) | Implementa la RFC 6455 sobre un flujo ordenado de bytes con un límite de memoria predefinido. | [Lectura y escritura de tramas](engine_example_test.go) |

Ninguno de los dos adaptadores admite HTTP/3 ni extensiones de WebSocket como la compresión.

## Primeros pasos

Para instalar ambos adaptadores, ejecute este comando en su módulo de Go.

```sh
go get code.hybscloud.com/zws/urex code.hybscloud.com/zws/upgrade
```

Puede probar el núcleo portátil sin iniciar un servidor. Con Go 1.27 o posterior y las dependencias de [go.mod](go.mod), ejecute el [ejemplo de escritura parcial](engine_example_test.go) desde la raíz del repositorio.

```sh
go test -timeout 120s -count=1 -v -run '^ExampleConn_Send$' .
```

El ejemplo simula una interrupción tras escribir la cabecera y los dos primeros bytes de `hello`. Si la escritura se reanuda con `llo`, la prueba muestra `PASS`.

Los dos [adaptadores nativos](agents/implementation.md#linux-binding) requieren Linux 6.18 o posterior con `io_uring` habilitado. La integración continua usa el [compilador de Go con funciones intrínsecas de atomix](.github/setup-go.sh).

### Ejecutar un servidor de eco local

Desde la raíz del repositorio, inicie el [servidor de eco HTTP/1.1](examples/echo/main_linux.go). Solo escucha en la interfaz de bucle local y acepta solicitudes a `/chat` sin la cabecera `Origin`.

```sh
go run ./examples/echo
```

Cuando el servidor muestre `Listening on ws://127.0.0.1:8081/chat`, ejecute este cliente en otra terminal con Node.js 24.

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

El cliente muestra `hello` y `Close 1000`. Solo termina con éxito si recibe el eco esperado y la conexión se cierra con normalidad en menos de cinco segundos. Pulse Ctrl+C en la terminal del servidor para liberar el puerto 8081.

Para comprobar el intercambio solo con Go, ejecute `go test -timeout 120s -count=1 -v -run '^TestEcho$' ./examples/echo`. La prueba inicia su propio servidor en un puerto libre y muestra `PASS` si todo funciona.

## Implementar un servicio de eco sobre HTTP/2

Para usar `wss://`, configure un proxy inverso que termine la conexión TLS. En los ejemplos siguientes, el proxy se conecta al puerto 8080 directamente por HTTP/2 en claro, sin negociación previa, y reenvía las solicitudes de Upgrade de HTTP/1.1 al puerto 8081.

El servidor de eco acepta solicitudes para `/chat` si el valor de la cabecera Origin es `https://example.com`. El manejador `echo` devuelve cada mensaje de texto o binario de hasta 4 KiB en cuanto lo recibe completo. Si al responder encuentra la cola de envío llena, inicia el cierre del WebSocket en ese flujo con el código 1013.

El [ejemplo completo](urex/example_test.go) importa `code.hybscloud.com/zh2/urex` como `h2urex` y `code.hybscloud.com/zws/urex` como `wsurex`. Los dos bloques siguientes forman el cuerpo de `func serveEcho(ctx context.Context, addr string) error`.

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

En `Accept`, compruebe la ruta, el origen y las credenciales que exija el servicio. Devuelva una cadena vacía para continuar sin subprotocolo o elija uno de los nombres propuestos por el cliente, de hasta 1024 bytes. Si omite esta función, el servidor rechazará todas las solicitudes de apertura de WebSocket.

Cree el adaptador HTTP/2 con las opciones que devuelve `ws.Wrap`. Instale `ws.Middleware(h2)` una sola vez. Ya incluye el manejador HTTP/2 y deriva las solicitudes HTTP ordinarias a las funciones que haya configurado para atenderlas. El ejemplo reserva 1 MiB para los búferes registrados.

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

Inicie el servicio con `serveEcho(ctx, "127.0.0.1:8080")`. La llamada a `urex.ListenAndServe` ejecuta el bucle de eventos.

El servidor inicia el temporizador `OpenTimeout` en cuanto tiene que aplazar el envío de la respuesta HTTP/2. Conserva la decisión de `Accept` y comprueba el plazo original antes de cada reintento y antes de invocar `OnOpen`.

## Aceptar una solicitud de Upgrade de HTTP/1.1

Un navegador puede solicitar un WebSocket antes de establecer una conexión HTTP/2. El [ejemplo de Upgrade](upgrade/example_test.go) ofrece el mismo servicio de eco en un segundo puerto. Defina `echo` en la función que inicia el servicio y páselo como argumento con las mismas opciones del ejemplo anterior.

Importe `code.hybscloud.com/zws/upgrade` y use el siguiente bloque como cuerpo de `func serveUpgrade(ctx context.Context, addr string, echo zws.Options) error`.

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

Inicie el segundo servicio con `serveUpgrade(ctx, "127.0.0.1:8081", echo)`. Configure el proxy para que conserve la cabecera `Host: example.com` al reenviar las solicitudes a esta dirección local. El manejador comprueba el host, el destino de la solicitud y el origen.

El servidor invoca `Accept` como máximo una vez por solicitud válida. Si ya ha vencido el plazo de apertura, omite la llamada. Los campos de la solicitud son de solo lectura y solo están disponibles durante la llamada.

Si no puede escribir de inmediato, el servidor conserva la respuesta preparada. Antes de cada reintento, vuelve a comprobar que el transporte permite el envío y que el plazo original sigue vigente.

## Abrir un túnel HTTP/2 hacia otro servicio

El adaptador HTTP/2 también puede abrir un WebSocket como cliente. Proporcione una función `Core.Mask` que devuelva una clave de enmascaramiento nueva e impredecible para cada trama sin bloquear el bucle de eventos. Si devuelve `iox.ErrWouldBlock`, el proveedor debe despertar el bucle cuando disponga de una clave.

Para conectarse al servidor de eco en el puerto 8080, envíe una solicitud de CONNECT extendido con estas cabeceras.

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

Si ofrece subprotocolos, el cliente comprueba la longitud total de los valores de `sec-websocket-protocol` antes de reservar espacio para la sesión. El límite de 1024 bytes incluye una coma entre campos. Si se supera, la llamada devuelve `wsurex.ErrOpening` incluso cuando no queda espacio para otra sesión.

### Solicitar un túnel

Configure `zh2.Options.OnReady` antes de llamar a `ws.Wrap`. Para solicitar el túnel en cuanto esté lista la conexión HTTP/2, llame a `ws.Open(conn, headers)` desde esa función. La referencia a la conexión solo es válida durante la llamada.

Si necesita aplazar la solicitud o volver a intentarlo, ejecute `endpoint, ok := h2.Endpoint(conn)` antes de salir de la función. Si `ok` es verdadero, guarde la referencia al extremo de la conexión para llamar a `ws.OpenEndpoint(endpoint, headers)` en el mismo bucle de eventos.

- Si el error es `nil`, la solicitud CONNECT está en cola. El cliente integrado en el entorno de ejecución inicia el temporizador `OpenTimeout` y espera la respuesta. Si la apertura falla después, `OnOpenError` recibe la causa. Si vence el plazo, recibe `zws.ErrDeadline`.
- Si recibe `iox.ErrWouldBlock`, conserve la referencia al extremo de la conexión y las cabeceras. Cuando se reactive el bucle de eventos, compruebe de nuevo los permisos y el plazo de la aplicación antes de reintentar la apertura fuera de la función de retorno.
- Si `zh2.Options.Check` devuelve `iox.ErrMore`, conserve la solicitud. Cuando la política lo permita, [el cliente debe volver a enviarla](agents/architecture.md#opening-a-tunnel).

Si se alcanzó el límite de sesiones y se configuró `Core.Wake`, el adaptador llama a esa función en cuanto queda espacio para otra sesión. Una sola notificación puede abarcar varias solicitudes sin reservar espacio para ninguna. Los cambios en HTTP/2 y en las políticas de la aplicación requieren sus propias notificaciones.

## Trabajar con una sesión abierta

Registre `OnOpen` para recibir una referencia `Session` y enviar el primer mensaje. El momento de la llamada depende del protocolo y del papel de cada extremo.

| Extremo | Cuándo se invoca `OnOpen` |
|---|---|
| Servidor HTTP/2 | `zh2` ha puesto en cola las cabeceras de la respuesta `200`. |
| Cliente HTTP/2 | El adaptador ha validado la respuesta favorable del servidor. |
| Servidor HTTP/1.1 | Se ha escrito correctamente la respuesta `101` en el extremo local y el transporte ha liberado el búfer. |

Conserve la referencia de la sesión para enviar comandos más tarde desde el mismo bucle de eventos. Obtenga el núcleo con `Session.Core()` solo cuando lo necesite. Al finalizar la sesión, los comandos que usen la referencia anterior devolverán `zws.ErrStale` aunque otra sesión reutilice el núcleo.

`Session.Subprotocol()` devuelve el nombre elegido como una secuencia de bytes de solo lectura. Cópielo si necesita conservarlo después de que termine la sesión. El método devuelve `nil` si no se eligió ningún subprotocolo o si la sesión ya terminó.

### Enviar un mensaje

El manejador de eco puede pasar `m.Payload` directamente a `Send` porque, si el envío se acepta, la función copia los bytes antes de devolver el control. Si necesita los datos más tarde, por ejemplo para reintentar el envío, haga su propia copia antes de salir de `OnMessage`.

Si `Session.Send` o `Ping` acepta el comando, lo pone en cola y devuelve un ticket para seguir la escritura local. Si devuelve un error, no se ha puesto nada en cola.

| Resultado de la llamada | Paso siguiente |
|---|---|
| Error `nil` | `Result.Released` ya es verdadero y puede reutilizar su propio búfer. Un segundo envío duplicaría el comando. |
| `iox.ErrWouldBlock` | Conserve los datos y reintente el envío cuando desaparezca la causa del bloqueo. Si la cola está llena, [devuelva un ticket completado](engine_example_test.go) para liberar espacio. |
| `iox.ErrMore` | Siga las reglas de reintento de la función que devolvió la señal. |
| `zws.ErrClosed` | No vuelva a intentarlo en esta sesión. Durante el cierre, `Session.Valid()` aún puede devolver verdadero. |
| Cualquier otro error | Resuelva la causa antes de decidir si vuelve a intentarlo. |

### Comprobar la escritura local

Consulte el progreso con `Ticket.Observe`. `Result.Written` cuenta los bytes escritos de la carga útil. `Result.WireWritten` incluye también la cabecera WebSocket y la clave de enmascaramiento, si la hay. Ambos contadores incluyen los bytes que el transporte indique haber escrito incluso cuando informe de un error.

Cuando `Result.Done` sea verdadero, compruebe `Result.Err` y llame a `Ticket.Return` una sola vez, incluso si se canceló la operación. Al devolver el ticket se libera el espacio del comando y se invalidan todas las copias del ticket. El servidor de eco lo devuelve en `OnComplete`.

Si el transporte aún retiene una trama, `OnComplete` puede ejecutarse después de `OnClose`. Por ejemplo, en [ExampleTicket_Observe](engine_example_test.go), la conexión se cierra al vencer el plazo. El transporte informa después de un error de escritura. El ticket registra el error y los cuatro bytes escritos, dos de ellos de carga útil.

### Asociar cada respuesta a su solicitud

El cliente puede recibir una respuesta antes de que se le confirme la escritura local. En el [ejemplo de edición](urex/example_session_test.go), el cliente envía dos cambios por el mismo WebSocket. Cada cambio sigue un protocolo de `sess` que asocia la solicitud con su respuesta. El servidor devuelve la revisión 10 para la solicitud 17 y la revisión 15 para la solicitud 18.

`takt.Step` ejecuta cada intercambio hasta la operación de envío. Antes de cada intento, el cliente comprueba con `cove` que puede iniciar otro intercambio y tiene permiso para enviar. Si la cola está llena, conserva la misma suspensión de `kont`, los datos pendientes y el plazo original. Cuando `Send` tiene éxito, el cliente guarda el ticket y el identificador de la solicitud y reanuda la ejecución una sola vez.

`tempo.Both` registra por separado la escritura local y la respuesta correspondiente. Este cliente solo tiene espacio para un comando. Antes de enviar el segundo cambio, debe devolver el primer ticket y procesar la respuesta.

En una de las [pruebas de temporización](urex/session_turn_test.go), el cliente deja de esperar en el instante 10, pero aún puede asociar la respuesta a la solicitud por su identificador si llega antes del instante 20. La respuesta llega en el instante 12 y permite enviar el siguiente cambio. La primera solicitud sigue figurando como expirada.

## Cerrar una sesión

Llame a `Session.Close` mientras el bucle de eventos siga activo. Si [controla directamente el entorno de ejecución](agents/architecture.md#service-and-retirement), siga llamando a `Poll` durante el cierre. Para que el cierre sea normal, los dos extremos deben intercambiar tramas Close y finalizar el flujo en ambos sentidos. Devuelva todos los tickets completados para que el adaptador pueda reutilizar el espacio de la sesión.

`OpenTimeout` y `CloseTimeout` tienen un valor predeterminado de cinco segundos cada uno. Si vence el plazo de cierre, se cancela el flujo HTTP/2 afectado o se cierra toda la conexión TCP que pasó de HTTP/1.1 a WebSocket.

Al cancelar el contexto del servidor se inicia el apagado del entorno de ejecución. Si `urex.ListenAndServe` devuelve un `*urex.ShutdownError`, vuelva a llamar a `Runtime.Shutdown` desde la misma goroutine sobre la instancia indicada en el error.

## Usar el núcleo portátil

Los dos adaptadores para Linux controlan `Conn`. Si usa su propio transporte, complete la negociación de apertura antes de pasar bytes al núcleo. Ejecute en serie las operaciones sobre la conexión, su salida y sus tickets.

### Leer un mensaje

En este [ejemplo](engine_example_test.go), la primera lectura termina a mitad de la clave de enmascaramiento. `Input` deja intactos los bytes originales y conserva la posición de la máscara entre lecturas. La posición vuelve a cero con cada trama. La segunda lectura completa el mensaje y el ejemplo imprime `hi`.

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

Avance tantos bytes como indique `Input` antes de tratar el error. Si recibe `iox.ErrMore`, vuelva a pasar los bytes restantes al núcleo. Si recibe `iox.ErrWouldBlock`, espere más datos. Llame a `InputEnd` cuando el transporte indique EOF y el núcleo haya consumido los últimos bytes.

Si `AssemblyBytes` es mayor que cero, `OnMessage` recibe mensajes completos y validados. Si vale cero, `OnChunk` recibe los datos por partes a medida que llegan. Una parte posterior aún podría fallar la validación, así que espere a `End` antes de dar el mensaje por válido. Los datos solo son válidos durante cada llamada.

### Reanudar una escritura parcial

Después de `Send`, obtenga la siguiente salida con `NextOutput`. Llame a `Accept` cuando el transporte se haga cargo de ella. Una vez que el transporte deje de usar los bytes, pase a `Advance` el total de bytes escritos en ese intento, incluida la cabecera, y cualquier error que se haya producido.

En [`ExampleConn_Send`](engine_example_test.go), el transporte escribe los dos bytes de la cabecera y las letras `he` de `hello` antes de bloquearse. El ticket registra cuatro bytes escritos, dos de ellos de carga útil. Al reanudarse la escritura, `Output.Bytes()` devuelve solo `llo` para esa misma salida.

Con `Advance`, tanto `iox.ErrWouldBlock` como `iox.ErrMore` mantienen la salida activa incluso después del último byte. Si el transporte ya confirmó el resultado de la escritura, use `Settle(n, err)` en su lugar. Este método trata todo error distinto de nil como definitivo.

Después de enviar Close, mantenga la salida disponible para enviar Pong hasta recibir el Close del otro extremo. Si `Output.End()` es verdadero, cierre el sentido de envío del flujo aunque la salida esté vacía. En ese caso, llame a `Advance(0, nil)` cuando el transporte confirme el fin del flujo.

## Más información

[Especificación](spec/README.md) · [Guía de uso](agents/INDEX.md) · [Verificación](agents/verification.md) · [Pruebas de rendimiento](BENCHMARKS.md)

## Licencia

MIT. ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com).
