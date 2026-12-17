# Code rules

Provision command slots, input suffixes, masked-chunk scratch, assembly and control storage before execution. No hot-path heap allocation or capacity growth; measure first use separately from steady operation.

Check reserved bits, opcodes, minimal length encoding, the masking rule for the receiving role, control-frame limits, message bounds and UTF-8. UTF-8 state spans text fragments; mask offset restarts per wire frame. Do not unmask borrowed H2 input in place.

Preserve one output cursor and exact progress on partial failures. Close and pending Pong have reserved storage and run at legal frame boundaries. Replacing an unsent Pong is permitted; exposed bytes are immutable.

The HTTP/2 adapter uses exact H2 StreamRef generations and bounded session slots. Wrap hooks once during cold assembly, delegate unrelated streams and return only owned H2 tickets. `Step.Ready` means runnable work; peer credit, entropy and command-capacity waits require producer notifications.

The direct server validates one bounded opening. Preserve the request decision across blocked output and serve any retained frame suffix only after the 101 receipt succeeds and releases its buffer. Keep input loans, output receipts and user tickets separate until each returns.

The synchronous `WsConn` adapter retains its existing borrowed WriteFunc contract. Never retain that scratch slice in native asynchronous output.
