# zws

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zws.svg)](https://pkg.go.dev/code.hybscloud.com/zws)
[![CI](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zws/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zws/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zws)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

Avec `zws`, un service Go fondé sur [urex](https://code.hybscloud.com/urex) peut utiliser le même gestionnaire de messages WebSocket pour la méthode CONNECT étendue de HTTP/2 et la procédure Upgrade de HTTP/1.1. Chaque session reste sur la boucle d’événements qui l’a ouverte.

En HTTP/2, [zh2](https://code.hybscloud.com/zh2) gère le multiplexage et le contrôle de flux. Chaque WebSocket occupe un flux. Par exemple, un client de messagerie peut recevoir de nouveaux messages par WebSocket tout en consultant l’historique sur un autre flux de la même connexion TCP.

Après une mise à niveau HTTP/1.1, la connexion TCP est réservée à un seul WebSocket. Pour prendre en charge les deux protocoles, prévoyez deux ports d’écoute, chacun avec sa propre instance de `urex` et sa propre boucle d’événements `io_uring`.

| Paquet | Rôle | Exemple en Go |
|---|---|---|
| [`code.hybscloud.com/zws/urex`](urex) | Ouvre et accepte des tunnels avec la méthode CONNECT étendue de HTTP/2 ([RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html#section-5)). | [Serveur d’écho](urex/example_test.go) |
| [`code.hybscloud.com/zws/upgrade`](upgrade) | Accepte uniquement les requêtes Upgrade vers WebSocket sur un port HTTP/1.1 dédié ([RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.2.2)). | [Serveur Upgrade](upgrade/example_test.go) |
| [`code.hybscloud.com/zws`](agents/implementation.md#portable-core) | Implémente la RFC 6455 sur un flux ordonné d’octets avec une limite de mémoire fixée à l’avance. | [Lecture et écriture de trames](engine_example_test.go) |

Aucun des deux adaptateurs ne prend en charge HTTP/3 ni les extensions WebSocket telles que la compression.

## Premiers pas

Pour installer les deux adaptateurs, exécutez cette commande dans votre module Go.

```sh
go get code.hybscloud.com/zws/urex code.hybscloud.com/zws/upgrade
```

Vous pouvez essayer le cœur portable sans lancer de serveur. Avec Go 1.27 ou une version ultérieure et les dépendances de [go.mod](go.mod), exécutez l’[exemple d’écriture partielle](engine_example_test.go) à la racine du dépôt.

```sh
go test -timeout 120s -count=1 -v -run '^ExampleConn_Send$' .
```

L’exemple simule une interruption après l’écriture de l’en-tête et des deux premiers octets de `hello`. Si l’écriture reprend bien avec `llo`, le test affiche `PASS`.

Les deux [adaptateurs natifs](agents/implementation.md#linux-binding) nécessitent Linux 6.18 ou une version ultérieure avec `io_uring` activé. L’intégration continue utilise le [compilateur Go avec les fonctions intrinsèques d’atomix](.github/setup-go.sh).

### Lancer un serveur d’écho local

À la racine du dépôt, lancez le [serveur d’écho HTTP/1.1](examples/echo/main_linux.go). Il écoute uniquement sur l’interface de bouclage et accepte les requêtes vers `/chat` sans en-tête `Origin`.

```sh
go run ./examples/echo
```

Lorsque le serveur affiche `Listening on ws://127.0.0.1:8081/chat`, exécutez ce client dans un autre terminal avec Node.js 24.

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

Le client affiche `hello`, puis `Close 1000`. Il ne renvoie un code de succès que s’il reçoit l’écho attendu et que la connexion se ferme normalement dans les cinq secondes. Appuyez sur Ctrl+C dans le terminal du serveur pour libérer le port 8081.

Pour vérifier l’échange avec Go seul, exécutez `go test -timeout 120s -count=1 -v -run '^TestEcho$' ./examples/echo`. Le test lance son propre serveur sur un port libre et affiche `PASS` en cas de succès.

## Créer un service d’écho sur HTTP/2

Pour `wss://`, confiez la terminaison TLS à un proxy inverse. Dans les exemples qui suivent, le proxy se connecte directement au port 8080 en HTTP/2 en clair, sans négociation préalable, et transmet les requêtes Upgrade de HTTP/1.1 au port 8081.

Le serveur d’écho accepte les requêtes adressées à `/chat` dont l’en-tête Origin vaut `https://example.com`. Le gestionnaire `echo` renvoie chaque message texte ou binaire de 4 Kio maximum dès qu’il l’a reçu en entier. Si la file d’envoi est pleine au moment de répondre, il amorce la fermeture du WebSocket sur ce flux avec le code 1013.

L’[exemple complet](urex/example_test.go) importe `code.hybscloud.com/zh2/urex` sous le nom `h2urex` et `code.hybscloud.com/zws/urex` sous le nom `wsurex`. Les deux blocs suivants forment le corps de `func serveEcho(ctx context.Context, addr string) error`.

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

Dans `Accept`, vérifiez le chemin, l’origine et les justificatifs d’identité exigés par le service. Pour continuer sans sous-protocole, renvoyez une chaîne vide. Sinon, choisissez l’un des noms proposés par le client, dans la limite de 1 024 octets. Si vous omettez cette fonction, le serveur refuse toute demande d’ouverture de WebSocket.

Créez l’adaptateur HTTP/2 avec les options renvoyées par `ws.Wrap`, puis installez `ws.Middleware(h2)` une seule fois. Ce middleware inclut le gestionnaire HTTP/2 et transmet les requêtes ordinaires à vos fonctions de rappel existantes. L’exemple réserve 1 Mio pour les tampons enregistrés.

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

Lancez le service avec `serveEcho(ctx, "127.0.0.1:8080")`. L’appel à `urex.ListenAndServe` pilote la boucle d’événements.

Le serveur démarre le temporisateur `OpenTimeout` dès qu’il doit différer l’envoi de la réponse HTTP/2. Il conserve la décision prise par `Accept` et vérifie le délai initial avant chaque nouvelle tentative et avant d’appeler `OnOpen`.

## Accepter une requête Upgrade de HTTP/1.1

Un navigateur peut demander l’ouverture d’un WebSocket avant d’avoir établi une connexion HTTP/2. L’[exemple de mise à niveau](upgrade/example_test.go) propose le même service d’écho sur un second port. Définissez `echo` dans la fonction appelante avec les mêmes options que précédemment et passez cette valeur en argument.

Importez `code.hybscloud.com/zws/upgrade` et utilisez le bloc suivant comme corps de `func serveUpgrade(ctx context.Context, addr string, echo zws.Options) error`.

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

Lancez le second service avec `serveUpgrade(ctx, "127.0.0.1:8081", echo)`. Configurez le proxy pour qu’il conserve l’en-tête `Host: example.com` lors du transfert vers cette adresse de bouclage. Le gestionnaire vérifie le nom d’hôte, la cible de la requête et l’origine.

Le serveur appelle `Accept` au plus une fois par requête valide. Si le délai d’ouverture a déjà expiré, il omet cet appel. Les champs de la requête sont en lecture seule et ne sont accessibles que pendant cet appel.

Si l’écriture risque de bloquer, le serveur conserve la réponse préparée. Avant chaque nouvelle tentative, il vérifie que le transport autorise toujours l’envoi et que le délai initial n’a pas expiré.

## Ouvrir un tunnel HTTP/2 vers un autre service

L’adaptateur HTTP/2 peut également ouvrir un WebSocket en tant que client. Fournissez une fonction `Core.Mask` qui renvoie une nouvelle clé de masquage imprévisible à chaque trame sans bloquer la boucle d’événements. Si elle renvoie `iox.ErrWouldBlock`, le fournisseur doit réveiller la boucle dès qu’une clé est disponible.

Pour joindre le serveur d’écho sur le port 8080, envoyez une requête CONNECT étendue avec les en-têtes suivants.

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

Si vous proposez des sous-protocoles, le client vérifie la longueur totale des valeurs de `sec-websocket-protocol` avant de réserver un emplacement de session. La limite de 1 024 octets inclut une virgule entre les champs. Au-delà de cette limite, l’appel renvoie `wsurex.ErrOpening` même si tous les emplacements sont occupés.

### Demander l’ouverture d’un tunnel

Définissez `zh2.Options.OnReady` avant d’appeler `ws.Wrap`. Pour demander l’ouverture du tunnel dès que la connexion HTTP/2 est prête, appelez `ws.Open(conn, headers)` dans cette fonction de rappel. La référence à la connexion n’est valable que pendant l’appel.

Pour différer la demande ou pouvoir la renouveler, exécutez `endpoint, ok := h2.Endpoint(conn)` avant de quitter la fonction de rappel. Si `ok` est vrai, conservez cette référence pour appeler `ws.OpenEndpoint(endpoint, headers)` plus tard sur la même boucle d’événements.

- Si l’erreur vaut `nil`, la requête CONNECT est en file d’attente. Le client intégré au moteur d’exécution démarre le temporisateur `OpenTimeout` et attend la réponse. Si l’ouverture échoue ensuite, `OnOpenError` en indique la cause. À l’expiration du délai, cette fonction reçoit `zws.ErrDeadline`.
- Si l’appel renvoie `iox.ErrWouldBlock`, conservez la référence et les en-têtes. Au réveil de la boucle, vérifiez à nouveau les autorisations et l’échéance fixée par l’application avant de réessayer en dehors de la fonction de rappel.
- Si `zh2.Options.Check` renvoie `iox.ErrMore`, conservez la requête. Une fois l’envoi autorisé, [le client doit relancer la requête](agents/architecture.md#opening-a-tunnel).

Si tous les emplacements de session étaient occupés et que vous avez défini `Core.Wake`, l’adaptateur appelle cette fonction dès qu’une place se libère. Un seul réveil peut concerner plusieurs demandes et ne réserve aucune place. Les changements d’état de HTTP/2 et de politique applicative nécessitent leurs propres signaux de réveil.

## Utiliser une session ouverte

Définissez `OnOpen` pour recevoir une référence `Session` et envoyer le premier message. Le moment de l’appel dépend du protocole et du rôle de votre service.

| Rôle | Quand l’adaptateur appelle `OnOpen` |
|---|---|
| Serveur HTTP/2 | `zh2` a mis en file d’attente les en-têtes de la réponse `200`. |
| Client HTTP/2 | L’adaptateur a validé la réponse positive du serveur. |
| Serveur HTTP/1.1 | L’écriture locale de la réponse `101` a réussi et le transport a libéré le tampon de réponse. |

Conservez la référence de la session pour envoyer d’autres commandes sur la même boucle d’événements. Accédez au cœur avec `Session.Core()` uniquement au moment de l’utiliser. Une fois la session terminée, les commandes envoyées avec l’ancienne référence renvoient `zws.ErrStale`, même si une autre session réutilise le cœur.

`Session.Subprotocol()` renvoie le nom retenu sous forme d’octets accessibles en lecture seule. Copiez-le pour le conserver au-delà de la session. La méthode renvoie `nil` si aucun sous-protocole n’a été choisi ou si la session est terminée.

### Envoyer un message

Le gestionnaire d’écho peut passer `m.Payload` directement à `Send` car, en cas de succès, la fonction copie les octets avant de rendre la main. Si vous avez besoin des données plus tard, par exemple pour réessayer un envoi, faites-en une copie avant de quitter `OnMessage`.

En cas de succès, `Session.Send` et `Ping` mettent la commande en file d’attente et renvoient un ticket qui permet de suivre l’écriture locale. En cas d’erreur, la commande n’a pas été mise en file d’attente.

| Résultat de l’appel | Étape suivante |
|---|---|
| Erreur `nil` | `Result.Released` est déjà vrai. Vous pouvez réutiliser votre propre tampon. Un nouvel envoi dupliquerait la commande. |
| `iox.ErrWouldBlock` | Conservez les données et réessayez dès que le blocage est levé. Si la file est pleine, [rendre un ticket terminé](engine_example_test.go) libère une place. |
| `iox.ErrMore` | Suivez les règles de reprise de la fonction qui a renvoyé ce signal. |
| `zws.ErrClosed` | Ne réessayez plus sur cette session. Pendant la fermeture, `Session.Valid()` peut encore renvoyer vrai. |
| Toute autre erreur | Traitez la cause avant de décider s’il faut réessayer. |

### Suivre l’écriture locale

Consultez la progression avec `Ticket.Observe`. `Result.Written` compte les octets écrits pour la charge utile. `Result.WireWritten` inclut aussi ceux de l’en-tête WebSocket et de la clé de masquage éventuelle. Les deux compteurs tiennent compte des octets écrits même si le transport signale une erreur au cours de la même opération.

Dès que `Result.Done` est vrai, vérifiez `Result.Err` et appelez `Ticket.Return` une seule fois, même après une annulation. Rendre le ticket libère l’emplacement de la commande et invalide toutes les copies du ticket. Le serveur d’écho le rend dans `OnComplete`.

Si le transport détient encore une trame, `OnComplete` peut s’exécuter après `OnClose`. Par exemple, dans [ExampleTicket_Observe](engine_example_test.go), la connexion se ferme à l’expiration du délai. Le transport signale ensuite une erreur d’écriture. Le ticket indique l’erreur et le nombre d’octets écrits, soit quatre, dont deux de charge utile.

### Associer une réponse à sa requête

Le client peut recevoir une réponse avant la confirmation de l’écriture locale. Dans l’[exemple d’édition](urex/example_session_test.go), il envoie deux modifications sur un même WebSocket. Pour chacune, un protocole `sess` associe la requête à sa réponse. Le serveur renvoie la révision 10 pour la requête 17 et la révision 15 pour la requête 18.

`takt.Step` exécute chaque échange jusqu’à l’envoi. Avant chaque tentative, le client vérifie avec `cove` qu’il peut commencer un nouvel échange et qu’il a l’autorisation d’envoyer le message. Si la file est pleine, il conserve la même suspension de `kont`, les données à envoyer et l’échéance initiale. Lorsque `Send` réussit, il enregistre le ticket et l’identifiant de la requête, puis reprend une seule fois le calcul suspendu.

`tempo.Both` suit séparément l’écriture locale et la réponse correspondante. Ce client ne dispose que d’un seul emplacement de commande. Avant d’envoyer la seconde modification, il doit rendre le premier ticket et traiter la réponse.

Dans l’un des [tests de temporisation](urex/session_turn_test.go), le client cesse d’attendre à l’instant 10 mais peut encore associer une réponse à l’identifiant de la requête avant l’instant 20. La réponse arrive à l’instant 12. Le client peut alors passer à la modification suivante, même si le délai de la première requête a expiré.

## Fermer une session

Appelez `Session.Close` tant que la boucle d’événements est active. Si vous [pilotez directement le moteur d’exécution](agents/architecture.md#service-and-retirement), continuez à appeler `Poll` pendant la fermeture. Pour une fermeture normale, les deux parties doivent échanger des trames Close et terminer le flux dans les deux sens. Rendez tous les tickets terminés pour que l’adaptateur puisse réutiliser l’emplacement de la session.

Les délais `OpenTimeout` et `CloseTimeout` valent chacun cinq secondes par défaut. À l’expiration du délai de fermeture, l’adaptateur réinitialise le flux HTTP/2 concerné ou ferme toute la connexion passée de HTTP/1.1 à WebSocket.

L’annulation du contexte du serveur déclenche l’arrêt du moteur d’exécution. Si `urex.ListenAndServe` renvoie une erreur `*urex.ShutdownError`, rappelez `Runtime.Shutdown` depuis la même goroutine sur l’instance indiquée dans l’erreur.

## Piloter le cœur portable

Les deux adaptateurs Linux pilotent `Conn`. Si vous utilisez votre propre transport, terminez la négociation d’ouverture avant de transmettre les octets au cœur. Effectuez les appels sur la connexion, sa sortie et ses tickets les uns après les autres.

### Lire un message

Dans cet [exemple](engine_example_test.go), la première lecture s’arrête au milieu de la clé de masquage. `Input` laisse les octets d’origine intacts et conserve la position dans le masque d’une lecture à l’autre. Cette position revient à zéro au début de chaque trame. La seconde lecture complète le message et l’exemple affiche `hi`.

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

Avancez du nombre d’octets indiqué par `Input` avant de traiter l’erreur. Si l’appel renvoie `iox.ErrMore`, transmettez à nouveau les octets restants au cœur. S’il renvoie `iox.ErrWouldBlock`, attendez la suite des données. Appelez `InputEnd` une fois que le transport a signalé la fin du flux et que le cœur a consommé les derniers octets.

Si `AssemblyBytes` est strictement positif, `OnMessage` reçoit les messages complets après validation. Si la limite vaut zéro, `OnChunk` reçoit les données par morceaux à mesure qu’elles arrivent. La validation peut encore échouer sur un morceau ultérieur. Attendez donc `End` avant de considérer le message comme valide. Dans les deux cas, les données sont valides uniquement pendant le rappel.

### Reprendre une écriture partielle

Après `Send`, obtenez la sortie suivante avec `NextOutput`. Appelez `Accept` quand le transport la prend en charge. Dès que le transport a fini d’utiliser les octets, transmettez à `Advance` le nombre total d’octets écrits lors de cette tentative, en-tête compris, et toute erreur éventuelle.

Dans [`ExampleConn_Send`](engine_example_test.go), le transport écrit les deux octets de l’en-tête et les lettres `he` de `hello` avant de se bloquer. Le ticket indique quatre octets écrits, dont deux de charge utile. À la reprise, `Output.Bytes()` sur la même sortie ne renvoie plus que `llo`.

Avec `Advance`, `iox.ErrWouldBlock` et `iox.ErrMore` maintiennent la sortie active même après le dernier octet. Si le transport vous transmet le résultat définitif de l’écriture, utilisez plutôt `Settle(n, err)`. Cette méthode traite toute erreur non nulle comme définitive.

Après l’envoi de Close, gardez la sortie disponible pour les trames Pong jusqu’à réception du Close de l’autre partie. Si `Output.End()` vaut vrai, fermez le flux en émission même si la sortie est vide. Pour une sortie vide, appelez `Advance(0, nil)` lorsque le transport confirme la fin du flux.

## Pour aller plus loin

[Spécification](spec/README.md) · [Guide d’utilisation](agents/INDEX.md) · [Vérification](agents/verification.md) · [Mesures de performance](BENCHMARKS.md)

## Licence

MIT. ©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com).
