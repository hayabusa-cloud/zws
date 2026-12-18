# zws

Choose a [listener](agents/architecture.md) for the handshake. Mount HTTP/2 tunnels on their `zh2/urex` owner. Give HTTP/1.1 Upgrade a dedicated `urex` listener. Set capacity limits before startup. Serialize session calls, callbacks and ticket returns on the owner. Copy borrowed messages you need after the callback.

For a [request and reply](agents/architecture.md#application-exchanges), use the roles the application needs.

- `sess` describes the messages each peer sends and receives.
- `takt.Step` runs the role to its next operation.
- `kont` holds the suspended send across retries.
- `cove` checks the current grant before each attempt.
- `iox` classifies control outcomes separately from byte counts.
- `tempo` tracks write completion and the matching reply independently.

For complex exchanges, use [Koto](https://code.hybscloud.com/Koto) to reason about message order and ownership, then compile supported roles to Go through its checked intermediate representation.

[Caller guide](agents/INDEX.md) · [Verification](agents/verification.md) · [Contributing](agents/AGENTS.md)
