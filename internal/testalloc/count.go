// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

// Package testalloc measures allocations in serial WebSocket tests.
package testalloc

import (
	"runtime"
	"runtime/debug"
)

// Reuses is the number of calls measured after first use.
const Reuses = 100

// Count returns separate allocation totals for the first call and the next
// Reuses calls. An integer average would hide an occasional allocation.
// The counters cover the whole process. Call Count only in serial tests.
func Count(run func()) (first, reused uint64) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	gc := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(gc)
	runtime.Gosched() // Let the parent test goroutine park before sampling.

	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	start := stats.Mallocs
	run()
	runtime.ReadMemStats(&stats)
	first = stats.Mallocs - start
	start = stats.Mallocs
	for range Reuses {
		run()
	}
	runtime.ReadMemStats(&stats)
	return first, stats.Mallocs - start
}
