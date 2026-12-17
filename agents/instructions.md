# Instructions

Read the affected source and contracts before editing. Keep changes in their owning layer, add meaningful black-box tests, and update public examples and profile boundaries when behavior changes.

Core work belongs in `engine*.go`; raw codecs in `frame.go`, `mask.go`, `close.go`. H2 opening and execution belong in `urex/`. Keep HTTP/1.1 Upgrade in `upgrade/` and common WebSocket field syntax in `internal/offer/`. Never add an H2 parser or socket owner to the WS core.

Follow [verification](verification.md) for portable, native and shared-vector checks. The Go tests embed `spec/vectors/frames.json`, so native test deployment needs only the locally built executables.
