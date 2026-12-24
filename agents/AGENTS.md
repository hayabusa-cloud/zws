# Working on zws

For application code, start with the [caller guide](INDEX.md). For package changes, find the affected layer in the [source map](implementation.md) and check its contract below.

## Keep ownership local

- The portable core owns framing, message validation, command order and close state. Keep socket I/O, HTTP parsing, TLS and application policy outside it.
- `zws/urex` uses one HTTP/2 owner for both tunnel roles. Wrap once, preserve unrelated HTTP callbacks, and return only the binding’s own parent tickets. Match streams by generation.
- `zws/upgrade` owns one opening per endpoint. Preserve the authorization decision and deadline across blocked writes. Account for input loans, transport receipts and application tickets separately.
- Share offer syntax through `internal/offer`. Keep the Upgrade import graph independent of `zh2`.

## Preserve progress and lifetime

Provision bounded storage before activation. Keep hot paths free of heap allocations, capacity growth, locks, waits and background goroutines. Measure first use and reuse separately.

Serialize execution. Respect the [callback rules](constraints.md#callbacks) and [exact byte counts](constraints.md#write-output). Keep exposed output immutable until the transport releases it. Finish cleanup in the driver and finalizer even when middleware consumes ordinary events.

## Check changes

Add a black-box regression that exercises the public call, its result and the next legal action. Update examples and [wire fixtures](../spec/README.md) when their contracts change. Run the affected [checks](verification.md#contributor-checks) and keep protocol, runtime and [cost measurements](../BENCHMARKS.md) separate. Publish reproducible measurement instructions and describe user-visible changes in release notes.
