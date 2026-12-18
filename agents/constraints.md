# Contracts

- One serialized caller owns each connection and its tickets/output. Input/output service and reuse are not reentrant.
- Mask and Check must not reenter the connection; Check is pure. Receive Check returns nil or a terminal failure and cannot pause delivery. Wake only schedules service. Notification callbacks may issue commands and return completed tickets.
- Message, chunk, Pong and peer-Close data are read-only callback-scoped borrows. These slices have capacity equal to their length. The same bound applies to the send guard’s payload and the synchronous writer’s encoded frame. Copy bytes that must outlive their callback.
- `Conn.Input` and `Conn.InputPair` leave caller bytes unchanged. The pair shares one step budget and returns one count across both slices. Retain exactly the unconsumed suffix. Returned progress is independent of `ErrMore` or `ErrWouldBlock`.
- Chunks are callback-scoped and provisional until End. Assembly publishes only valid complete messages. Retaining callback data requires an application-owned copy.
- `Send` reserves space and copies the bytes before returning success. On refusal, the caller still owns the unsent command. After success, retrying the command would send it twice.
- One Output holds immutable wire bytes until exact completion. Abort does not release a live lower reader. Tickets remain returnable after closure.
- `Output.Advance` records byte progress independently of its control result. `ErrWouldBlock`/`ErrMore` retain the output even with an empty suffix; later completion must still be reported, including EOF-only output.
- A terminal write error closes admission before `OnComplete`. The ticket records the bytes written and the write error. The connection keeps its first terminal cause. After success, `OnComplete` can return the ticket and reuse its slot if the session still accepts sends.
- Cancel queued commands in slot order. An Abort from a cancellation callback fixes the cause immediately. Finish the current pass before calling OnClose. An exposed frame still belongs to its reader.
- After callback-free revocation, ordinary owner service calls `Abort` to settle the close notification. Reuse requires that settlement, returned tickets and a released output.
- Client masks require fresh unpredictable entropy for each frame. The core has no hidden entropy source.
- Close stops new data sends, cancels queued `Send` and `Ping` commands whose output has never been exposed, finishes exposed frames and keeps the first deadline. Track the peer’s Close, completion of the local Close and transport EOF separately.
- Peer Close retires an unsent automatic Pong. Already exposed output remains immutable and must complete before local EOF; no frame follows that EOF.
- Mandatory driver/finalizer cleanup cannot depend on optional Handler event delivery.
- A direct listener gives the upgraded connection to one session. Keep its original endpoint identity and opening deadline through output pressure. Release the input loan after consuming or abandoning the suffix.
- H2 flow credit gates all WS bytes, including control frames. WS failure resets only its child stream when parent framing remains valid.
