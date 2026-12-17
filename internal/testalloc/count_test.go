// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package testalloc_test

import (
	"testing"

	"code.hybscloud.com/zws/internal/testalloc"
)

var retained []byte

func TestCount(t *testing.T) {
	calls := 0
	first, reused := testalloc.Count(func() {
		calls++
		// Count the first reuse and a single allocation later in the burst.
		switch calls {
		case 1, 2, 53:
			retained = make([]byte, 256)
		}
	})
	if calls != 1+testalloc.Reuses || first != 1 || reused != 2 {
		t.Fatalf("calls = %d, first = %d, reused = %d", calls, first, reused)
	}
}
