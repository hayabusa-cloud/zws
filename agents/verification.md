# Verification

Run from the repository root with Go 1.27+ for the portable core:

```bash
go test -timeout 120s -count=1 . ./internal/... ./upgrade/internal/handshake
go test -race -timeout 120s -count=1 . ./internal/... ./upgrade/internal/handshake
go test -timeout 120s -run '^$' -fuzz '^FuzzCoreInput$' -fuzztime=10s -parallel=2 .
go test -timeout 120s -run '^$' -fuzz '^FuzzOpening$' -fuzztime=10s -parallel=2 ./upgrade/internal/handshake
GOOS=windows GOARCH=amd64 go build . ./internal/offer ./upgrade/internal/handshake
GOOS=darwin GOARCH=arm64 go build . ./internal/offer ./upgrade/internal/handshake
```

For native verification, use the [Go compiler with atomix intrinsics selected by CI](../.github/setup-go.sh). Run vet and compile the regular and race test binaries on the trusted build host.

```bash
go vet ./...
go mod tidy -diff
mkdir -p /tmp/zws-tests/normal /tmp/zws-tests/race
go test -c -o /tmp/zws-tests/normal/ ./...
go test -race -c -o /tmp/zws-tests/race/ ./...
```

Copy only the executables to a real Linux 6.18+ host and run each with `-test.timeout=120s -test.v`. Native tests exercise inbound/outbound middleware, suppressed observers, reference wire peers, close/reset and provisioned allocations. Reject skipped required cases. Record compiler, source/binary identities, kernel and module graph with results. Local WSL compilation is not native runtime evidence.

Run `go test -count=1 -run '^(TestSession|TestReceipt|TestEdit|TestRole|TestWithdraw|ExampleSession)' ./urex` for the controlled exchanges, partial DATA writes, cancellation and feed ordering. Run the complete native binaries for both middleware placements, simultaneous connections, grant changes and slot reuse. The callback and fixed role have first-use and steady-state allocation checks. Measure the typed reference separately.

In the [driver cases](../urex/driver_test.go), `TestSessionAutomaticControlMask/retry` checks the first manual turn after entropy returns. `TestSessionEarlyInputEnd` checks that the negotiated name becomes unavailable before `OnClose`. `TestSessionEarlyInputEndKeepsWrite` checks that a prior write can complete without admitting a new send.

When changing service order, run `TestSessionResponseWake`, `TestSessionResponseCloseTimeout` and `TestSessionSiblingWake`. They check work queued by `OnOpen` during a retry and by callbacks on other sessions. Run `TestSessionSiblingAbort` and `TestSessionAbortWithHeldResult` when changing retirement. They check both callback orders, stream reset and reuse after ticket return. Include the buffered end cases when changing parser budgets.

The core tests cover partial headers and payloads, read-only masking, text fragmentation, malformed input, assembly, partial writes, stale capabilities and retirement. The [command tests](../engine_order_test.go) exercise immediate ticket reuse inside a callback, cancellation with an exposed frame and the largest queue. `TestCoreProvisionedAllocations` counts allocations on first use and across the next 100 exchanges separately. See the [benchmark instructions](../BENCHMARKS.md) for workload comparisons.

When changing write completion, run [ExampleTicket_Observe](../engine_example_test.go) for the callback order and [TestRetireSplitWrite](../upgrade/ownership_test.go) on the native listener. The peer receives the same frame prefix in both test cases. Check the accepted write, the queued command and the connection cause separately.

For opening changes, run `TestSessionReopen`, `TestNativeRoleReopen`, `TestOpeningWakeAfterWithdrawal` and `TestOpeningEndsBeforeResponse`. These cover a ticket held across closure, both application driver orders, simultaneous withdrawals and a peer ending its stream before the server can send its response.

For [GOAWAY](../urex/goaway_test.go), compare the `queued` and `peer-reset` cases in `TestOpeningDuringPeerShutdown`. The client reports `zws.ErrAbnormal` once in both cases. The server opens the new tunnel only in `peer-reset`.

The [HTTP/2 deadline tests](../urex/deadline_test.go) pause response delivery and a server retry on the owner. Check that each late opening fails once and the next stream can open. In the [Upgrade test](../upgrade/ownership_test.go) `TestOpeningExpiresWithinTurn/publication`, the peer receives 101 but the server reports `zws.ErrDeadline` and skips `OnOpen`.

For a manual HTTP/2 close, test both directions of the final DATA frame just before, at and after the deadline. Check that a Close request gets the full default interval when issued by an earlier driver or by an [Upgrade callback](../upgrade/deadline_test.go). Delay the WebSocket driver after both TCP directions end and verify that a late close reports `zws.ErrDeadline`.

In a one-slot reconnect test, return the completed application ticket and keep polling until `Policy.Stats().Residents` reaches zero. To test immediate reconnects separately, check the policy rejection count as well as `OnOpenError`.

The portable suite embeds the [frame vectors](../spec/vectors/frames.json). To run the wire cases alone, use the following command from the repository root.

```bash
go test -count=1 -run '^TestSharedFrame(Error)?Vectors$' .
```

Check the [HTTP/2 peers](../urex/native_test.go) and the [direct listener](../upgrade/native_test.go) independently. The [ownership tests](../upgrade/ownership_test.go) cover policy loss, expiry during callbacks, refusal and shutdown with a held ticket. The [scheduling tests](../upgrade/scheduling_test.go) cover shared record capacity, writer order and withdrawal. Check that `go list -deps ./upgrade` excludes zh2.

For browser testing, route both protocols from one TLS address to separate listeners. Load the launch page from a different origin in a fresh profile. Open a WebSocket before any HTTP request to the target and reconnect after a clean close. Then make an ordinary HTTP/2 request to the target and open another WebSocket. Record the negotiated protocol and stream identity. Verify the selected subprotocol, both payload directions and the close result for each connection. Browser reuse depends on the client and its connection pool.
