# Maintenance

Keep protocol code, public contracts, examples and tests consistent. When an operation fails partway through, check the error in the layer that reports it. Account for bytes already consumed or written and identify which owner must finish the work or release its resources.

Run the applicable [verification](verification.md) checks after source changes. When the wire contract changes, update [the frame vectors](../spec/vectors/frames.json) and run both the portable tests and the native peer cases.

Before distribution, run the checks with `GOWORK=off` to exercise the versions in [go.mod](../go.mod). Compare with the local workspace when a parent changes. Check the native compiler and kernel requirements independently from the portable core.

Describe user-visible scope and migration in release notes. Provide benchmark tools and measurement instructions, without publishing internal benchmark numbers or claiming unconditional zero overhead.
