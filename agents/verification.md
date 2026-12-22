# Verification

Run commands from the repository root. Set `GOWORK=off` to check the versions in [go.mod](../go.mod). When changing a dependency, also test against its working tree.

## Portable core

Use Go 1.27 or later. The [examples](../engine_example_test.go) check split input, partial writes and a ticket that outlives its connection.

```sh
go test -timeout 120s -count=1 . ./internal/... ./upgrade/internal/handshake
go test -race -timeout 120s -count=1 . ./internal/... ./upgrade/internal/handshake
```

For wire changes, update the [frame vectors](../spec/vectors/frames.json) and run `go test -count=1 -run '^TestSharedFrame(Error)?Vectors$' .` and both native peer suites. Check exact encoded bytes and the expected errors. [CI](../.github/workflows/ci.yml) also checks incremental input, opening grammar and cross-platform builds.

## Native bindings

Use the [compiler with atomix intrinsics selected by CI](../.github/setup-go.sh) for the Linux bindings. To check application exchanges without starting a listener, run the [edit example](architecture.md#application-exchanges) or this group.

```sh
go test -count=1 -run '^(TestSession|TestReceipt|TestEdit|TestRole|TestWithdraw|ExampleSession)' ./urex
```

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

## Release checks

The [CI workflow](../.github/workflows/ci.yml) runs the native suites on Linux amd64 and arm64. It records coverage separately on amd64. Each results artifact includes the test logs, compiler, dependencies, revision and binary checksums.

The [module consumer](../.github/workflows/consumer.yml) installs a published version in a clean Go module. It checks a partial write with the portable core and exercises both native bindings on loopback. To repeat the check, select **Run workflow** and enter the exact published version.

## Choose regression cases

| Change | Expected observation |
|---|---|
| [Command order](../engine_order_test.go) | Immediate slot reuse preserves send order. Cancellation leaves exposed output intact. |
| [GOAWAY](../urex/goaway_test.go) | In `TestOpeningDuringPeerShutdown`, both `queued` and `peer-reset` report one `zws.ErrAbnormal`. Only the latter opens a session on the server. |
| [HTTP/2 deadlines](../urex/deadline_test.go) | Late responses and retries fail once. A new stream can open. Check final DATA in each direction before, at and after the close deadline. |
| [Manual service](../urex/driver_test.go) | `TestSessionAutomaticControlMask/retry` retries when entropy returns. `TestSessionResponseWake` and `TestSessionSiblingWake` cover a send queued after a visit. |
| [Early input end](../urex/driver_test.go) | `TestSessionEarlyInputEnd` and `TestSessionEarlyInputEndKeepsWrite` revoke access before `OnClose` and preserve earlier writes. Also check buffered Close with small parser budgets. |
| [Session reuse](../urex/session_retirement_test.go) | Held tickets delay reuse. Returning a slot wakes pending openings. Check both driver orders with [`TestNativeRoleReopen`](../urex/session_native_test.go). |
| [Upgrade ownership](../upgrade/ownership_test.go) | `TestOpeningExpiresWithinTurn/publication` receives 101 without local `OnOpen`. `TestRetireSplitWrite` separates the write result from the connection cause at the same byte count. |
| [Upgrade scheduling](../upgrade/scheduling_test.go) | Returned credit wakes blocked writers in order. Test [timeouts](../upgrade/deadline_test.go) after a callback starts closing. |
| [Allocation cost](../BENCHMARKS.md) | Measure first use and reuse separately. Compare the typed role, fixed role and direct callbacks under equivalent work. |

The binding examples compile without opening sockets. Run `go test -timeout 120s -count=1 -v ./examples/echo` to check the [loopback server](../examples/echo/main_linux.go). [TestEcho](../examples/echo/main_linux_test.go) sends the bound address in `Host`, checks the opening policy, reuses send slots, verifies the 4 KiB message limit and completes a normal close. `TestFullQueue` checks that a full queue triggers Close 1013 before the first write and that the canceled send’s ticket is returned.

For the two bindings, check [`TestNativeBothRolesAndMandatoryLifecycle`](../urex/native_test.go) and [`TestColdOpeningAndReuse`](../upgrade/native_test.go). Exercise middleware that consumes notifications, simultaneous connections, policy changes and shutdown with a held ticket.

For a one-slot reconnect after retirement, return the ticket and poll until `Policy.Stats().Residents` reaches zero. For immediate reconnect, also inspect the policy rejection count.

## Browser checks

Route one TLS address to the two cleartext listeners. From a different origin in a fresh profile, open a WebSocket before any HTTP request to the target, then reconnect after clean closure. Make an ordinary HTTP/2 request to the target and open another WebSocket. Record the actual protocol and stream identity each time. Check the selected subprotocol, both payload directions and the close result. Browser connection reuse varies.
