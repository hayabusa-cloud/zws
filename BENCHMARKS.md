# Measure performance

Run from the module root with Go 1.27 or later. Keep the compiler, build flags, CPU placement, `GOMAXPROCS`, payload sizes and queue capacities fixed across comparisons. Use `GOWORK=off` to measure the versions in [go.mod](go.mod).

The [Benchmarks workflow](.github/workflows/benchmarks.yml) runs with `GOMAXPROCS=1` on pushes to main, relevant pull requests and manual runs. Its job summary reports the mean of ten samples for each workload. Download `benchmark-measurements` for the samples, toolchains and host details.

## Portable core

```bash
go test -timeout 120s -run '^$' -bench . -benchmem -benchtime=200ms -count=10 .
go test -timeout 120s -count=1 -run '^TestCoreProvisionedAllocations$' .
```

The frame, masking and reassembly benchmarks isolate codec work. [BenchmarkCoreMessage](engine_test.go) also measures incremental input, a copied send, output completion and ticket return.

[BenchmarkMaskPayload](bench_test.go) masks 1 KiB in place. [BenchmarkMaskedInput](bench_test.go) feeds a read-only binary frame to a server. The short case uses seven payload bytes. The other two use 4 KiB, either in one chunk or in 257-byte chunks to exercise all four mask positions. Throughput counts payload bytes.

[BenchmarkCommandQueue](engine_order_test.go) separates command selection from payload size. Each data frame carries one byte. Times are per round.

| Case | Work in one round |
|---|---|
| `idle-256` | Ask for output on an idle connection provisioned for 256 commands. |
| `burst-8`, `burst-256` | Fill the queue, write every frame and return every ticket. Divide the round time by the burst size for the mean cost per frame. |
| `held-255` | Send, write and return one command while 255 completed tickets still occupy their slots. |

[BenchmarkRetired](engine_order_test.go) measures one `Conn.Retired` call after closure with 8, 256 or 65,535 command slots. The `held` cases retain only the ticket in the last slot. The `empty` cases return it before timing. Setup, cancellation and ticket returns run outside the timed loop.

For a focused comparison, run the same workload on each revision and save each result separately.

```bash
go test -timeout 120s -run '^$' -bench '^Benchmark(CoreMessage|CommandQueue|Retired)$' -benchmem -benchtime=200ms -count=10 .
```

## HTTP/1.1 opening

[BenchmarkOpening](upgrade/internal/handshake/opening_test.go) measures parsing a complete request, selecting an offered subprotocol and preparing the response in provisioned storage. The byte count includes the request headers. Run the native send check on a Linux host with io_uring enabled.

```bash
go test -timeout 120s -run '^$' -bench '^BenchmarkOpening$' -benchmem -benchtime=200ms -count=10 ./upgrade/internal/handshake
go test -timeout 120s -count=1 -run '^TestNativeSendAllocations$' ./upgrade
```

## Linux binding

Use Linux 6.18+ and the stack's atomix intrinsics compiler. The binding benchmarks drive HTTP/2 peers in memory. The native allocation test also exercises the runtime on a real kernel.

```bash
go test -timeout 120s -run '^$' -bench '^Benchmark(Subprotocols|DeferredInput|RetainedInput|SessionLookup|SiblingBurst|OrdinaryHTTP2)$' -benchmem -benchtime=200ms -count=10 ./urex
go test -timeout 180s -run '^$' -bench '^BenchmarkSessionCycle$' -benchmem -benchtime=200ms -count=10 ./urex
go test -timeout 120s -count=1 -run '^Test(BindingProvisionedAllocations|NativeProvisionedMessageAllocations|SessionTurnCost)$' -v ./urex
```

- [BenchmarkSubprotocols](urex/opening_test.go) opens and resets a tunnel with 2, 32 or 256 distinct subprotocols. Each iteration includes both peers, selection and session reuse.
- [BenchmarkDeferredInput](urex/binding_test.go) delivers one masked message with a one-byte parser quantum. It includes admission, flow control and payload callbacks.
- [BenchmarkRetainedInput](urex/binding_test.go) keeps 64 KiB queued. Each visit consumes one 64-byte masked frame and admits another. Throughput counts 58 payload bytes per frame.
- [BenchmarkSessionLookup](urex/slots_test.go) resolves the last opened core to its current session with 1, 32 or 512 active tunnels. Setup and opening occur outside the timed loop.
- [BenchmarkSiblingBurst](urex/driver_test.go) delivers one message on each of three tunnels and returns all three tickets. Compare one shared HTTP/2 command slot with three slots. The sparse cases keep three tunnels active with 32 or 4,096 sessions provisioned.
- [BenchmarkOrdinaryHTTP2](urex/slots_test.go) measures a GET and its 204 response through the wrapped HTTP/2 callbacks. Compare empty bindings at both capacities, then keep 128 tunnels open on the larger binding. Only the HTTP/2 parents run during each request.
- [BenchmarkSessionCycle](urex/session_cost_test.go) compares the callback, fixed and typed edit examples. Each round covers opening, the selected exchanges, ticket returns, the close handshake and retirement. Compare implementations within the same scenario.

## Interpret the results

Use `benchstat` with the two sample files when available. Compare paths with the same protocol, ownership, copy and failure semantics. To assess tail latency, measure individual completion times under a representative offered load.

The allocation tests count the first operation after provisioning and the total over the next 100 operations separately. A per-operation average can hide a single allocation. The counters include the whole process, so run these tests serially and use an allocation profile to locate unexpected costs. Account separately for construction, payload copies and application callbacks.

For a CPU profile, select a single workload. Check compiler diagnostics separately for escaping values.

```bash
go test -timeout 120s -run '^$' -bench '^BenchmarkCommandQueue$/^burst-256$' -benchtime=2s -cpuprofile cpu.out .
go tool pprof -top cpu.out
go build -gcflags='code.hybscloud.com/zws=-m=2' .
```
