# Verification

Run from the module root with Go 1.27 or later. Set `GOWORK=off` to use [go.mod](../go.mod). Look for `PASS` on each named test and example. Go checks example output automatically.

## Portable core

```sh
go test -count=1 -timeout=120s -v -run '^(ExampleNewConn|ExampleConn_Send|ExampleTicket_Return|ExampleTicket_Observe)$' .
go test -count=1 -timeout=120s -v -run '^TestCore(SendOwnershipAndProgress|OutputControlWithCompleteProgress|CloseWaitsForBothWireAndEnd|ClosePriorityAbortAndEOF)$' .
```

- The [examples](../engine_example_test.go) deliver `hi` from split input. Four wire bytes of the `hello` frame cover the header and `he`. Resume at `llo`.
- In `ExampleTicket_Return`, the second send reports `queue full` until the first ticket is returned. In `ExampleTicket_Observe`, `OnClose` precedes the final write error.
- The [output tests](../engine_test.go) check that clearing the source after `Send` preserves the frame. If the last byte comes with `iox.ErrMore` or `iox.ErrWouldBlock`, the ticket stays pending until the [final result](constraints.md#write-output).
- When Close and EOF share an output, writing the last byte leaves `End()` true until the transport confirms EOF. A held ticket or outstanding output prevents reuse.

### Synchronous writer

```sh
go test -count=1 -timeout=120s -v -run '^TestWsConn(RetriesBlockedAutoPong|FeedDataRetriesAfterCapacityRefusal|FeedDataDeliversBeforeReassemblyError)$' .
```

In the [`WsConn` tests](../conn_test.go), `FeedData(nil)` retries a blocked Pong without replaying earlier messages. Split a batch refused for lack of receive space. A [reassembly error](implementation.md#synchronous-adapter) can occur after delivery.

## Native bindings

Use Linux and the [Go compiler with atomix intrinsics selected by CI](../.github/setup-go.sh). The loopback tests require Linux 6.18+ with `io_uring` enabled.

### Request and reply

Run the [edit exchange](architecture.md#application-exchanges) without a listener.

```sh
go test -count=1 -timeout=120s -v -run '^(ExampleSession_Send|TestEditAdmission|TestSessionReceiptOverlap|TestSessionTurn|TestSessionCloseDuringEdit|TestReceiptCommandFailure)$' ./urex
```

- The example expects `17 10` and `18 15`. A [blocked send](../urex/session_exchange_test.go) keeps the same suspension. In `early-return`, the client returns the ticket before reply 17. In `late-driver`, reply 17 arrives while the ticket is pending.
- A [reply at the deadline](../urex/session_turn_test.go) arrives too late. In `TestReceiptCommandFailure`, the server keeps revision 10 and the original receipt after the write fails.
- In `TestSessionCloseDuringEdit`, closing withdraws a send waiting for permission. A reply to an edit sent before Close still reaches the client.

### HTTP/2 tunnels

```sh
go test -count=1 -timeout=120s -v -run '^TestNative(BothRolesAndMandatoryLifecycle|RoleReopen|RoleSharedOwner|ExpiredResponseBeforeRetry|LateResponseRetry)$' ./urex
go test -count=1 -timeout=120s -v -run '^Test(OpeningRequestGuard|BindingBlockedResponseAndOpeningDeadline|OpeningDuringPeerShutdown|SessionResponseWake|SessionResponseCloseTimeout|SessionAutomaticControlMask|SessionTerminalWriteSignal)$' ./urex
```

- On [loopback](../urex/native_test.go), the peers negotiate `chat`, transfer 300 payload bytes and close. With [one session slot](../urex/session_native_test.go), reopening immediately after ticket return blocks. The next slot release wakes the retry in either driver order.
- [Two sessions](../urex/session_shared_test.go) use the same request ID. One reply waits for permission while the other reply and an ordinary GET complete. Wake the application driver when permission changes.
- On the client, a [request guard](../urex/opening_test.go) returning a wrapped `iox.ErrMore` leaves no timer running. Once permission returns, only an explicit retry opens a stream.
- On the server, a [pending response](../urex/binding_test.go) keeps its deadline when the guard switches from `iox.ErrWouldBlock` to `iox.ErrMore`. Each opening calls `Accept` once, including when the deadline expires with `zws.ErrDeadline`.
- The [retry tests](../urex/deadline_test.go) cover expiry before and during response admission. In the first case the server skips the guard. In the second it collects the accepted response ticket. Both report `zws.ErrDeadline` without calling `OnOpen`.
- In [manual service](../urex/driver_test.go), a send from `OnOpen` after a response retry sets `Ready`. If `OnOpen` calls `Close`, the same step reports the close deadline even when the response still holds the only command slot.
- A blocked Pong resumes when masking entropy returns.
- In `TestSessionTerminalWriteSignal`, the parent closes during a DATA write. The ticket stays pending until release, then reports the exact byte counts and parent error. The connection keeps `zws.ErrAbnormal`.
- After [GOAWAY](../urex/goaway_test.go), `queued` and `peer-reset` both report `zws.ErrAbnormal`. Only the latter opened the new session on the server.

### HTTP/1.1 Upgrade

```sh
go test -count=1 -timeout=120s -v ./examples/echo
go test -count=1 -timeout=120s -v -run '^Test(ColdOpeningAndReuse|OpeningExpiresWithinTurn|RejectedOpening|PolicyDenialAfterRefusal|RetireSplitWrite)$' ./upgrade
```

- The [echo tests](../examples/echo/main_linux_test.go) check the bound Host, path, Origin, 4 KiB limit, ticket reuse and normal close. With one full slot, the example sends Close 1013 and returns the canceled ticket.
- On [reconnect](../upgrade/native_test.go), the old handle stays stale.
- In [`TestOpeningExpiresWithinTurn`](../upgrade/ownership_test.go), `beforeAccept` skips `Accept` and `decision` calls it once. Neither sends a response. The peer receives 101 in `publication` and 403 in `refusal`. All four cases report `zws.ErrDeadline` without calling `OnOpen`.
- In `TestRejectedOpening/busy`, `OnOpenError` receives the original refusal wrapping `iox.ErrWouldBlock`. In `TestPolicyDenialAfterRefusal`, the peer receives the same 403, but policy denies resumption before the driver collects the write result. The callback receives `urex.ErrPolicyGuard`.
- In `TestRetireSplitWrite`, the ticket reports 8,192 wire bytes and 8,188 payload bytes. It preserves the policy error or disconnect cause even when `OnClose` reports `zws.ErrAbnormal`.

## Contributor checks

When changing a dependency, also test against its working tree. For the portable packages, run both modes.

```sh
go test -timeout 120s -count=1 . ./internal/... ./upgrade/internal/handshake
go test -race -timeout 120s -count=1 . ./internal/... ./upgrade/internal/handshake
```

For wire changes, update the [frame vectors](../spec/vectors/frames.json) and run the [frame tests](../spec/README.md#run-the-frame-tests) and both native peer suites. Check exact encoded bytes and the expected errors. [CI](../.github/workflows/ci.yml) also checks incremental input, opening grammar and cross-platform builds.

For the full suite, build on the trusted host. The binaries embed the wire fixtures.

```sh
go vet ./...
go mod tidy -diff
out=$(mktemp -d)
mkdir "$out/normal" "$out/race"
go test -c -o "$out/normal/" ./...
go test -race -c -o "$out/race/" ./...
```

Run every binary in both directories with `-test.timeout=120s -test.v` on Linux 6.18+ with `io_uring` enabled. For a separate test host, transfer only the executables. Check for failures and skipped cases. Record the compiler, kernel, module graph and source and binary identities. The [kernel job](../.github/workflows/ci.yml) lists the expected binaries. Check that `go list -deps ./upgrade` excludes `zh2` and its subpackages.

### Choose regression cases

| Change | Expected observation |
|---|---|
| [Command order](../engine_order_test.go) | Immediate slot reuse preserves send order. Cancellation leaves exposed output intact. |
| [HTTP/2 deadlines](../urex/deadline_test.go) | Late responses and retries fail once. A new stream can open. Check final DATA in each direction before, at and after the close deadline. |
| [HTTP/2 input and wakeups](../urex/driver_test.go) | Early input end revokes access before `OnClose` and preserves earlier writes. Check buffered Close with small parser budgets and work queued after a sibling’s visit. |
| [Session reuse](../urex/session_retirement_test.go) | Held tickets delay reuse. Returning a slot wakes pending openings. |
| [Upgrade scheduling](../upgrade/scheduling_test.go) | Returned credit wakes blocked writers in order. Test [timeouts](../upgrade/deadline_test.go) after a callback starts closing. |
| [Allocation cost](../BENCHMARKS.md) | Measure first use and reuse separately. Compare the typed role, fixed role and direct callbacks under equivalent work. |

Exercise middleware that consumes notifications, simultaneous connections, policy changes and shutdown with a held ticket. For a one-slot Upgrade reconnect after retirement, return the ticket and poll until `Policy.Stats().Residents` reaches zero. For immediate reconnect, also inspect the policy rejection count.

### Release checks

The [CI workflow](../.github/workflows/ci.yml) runs the native suites on Linux amd64 and arm64. It records coverage separately on amd64. Each results artifact includes the test logs, compiler, dependencies, revision and binary checksums.

The [module consumer](../.github/workflows/consumer.yml) installs a published version in a clean Go module. It checks a partial write with the portable core and exercises both native bindings on loopback. To repeat the check, select **Run workflow** and enter the exact published version.

### Browser checks

Route one TLS address to the two cleartext listeners. From a different origin in a fresh profile, open a WebSocket before any HTTP request to the target, then reconnect after clean closure. Make an ordinary HTTP/2 request to the target and open another WebSocket. Record the actual protocol and stream identity each time. Check the selected subprotocol, both payload directions and the close result. Browser connection reuse varies.
