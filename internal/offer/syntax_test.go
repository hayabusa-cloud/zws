// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package offer_test

import (
	"testing"

	"code.hybscloud.com/zws/internal/offer"
)

func TestFieldForms(t *testing.T) {
	for value, valid := range map[string]bool{
		"a": true, "A_*'~": true, "": false, "two words": false, "a/b": false, "a\x7f": false,
	} {
		if offer.Token(value) != valid || offer.Token([]byte(value)) != valid {
			t.Error(value)
		}
	}
	var empty offer.Extensions
	if !empty.Complete() {
		t.Fatal("absent field")
	}
	for value, want := range map[string]bool{
		"permessage-deflate; client_max_window_bits": true,
		"a; flag; k = \"a\\b\", b;c=one":             true,
		",foo ,":                                     true, "a;=\tx": false, "a; x=\"x y\"": false, "a; x=\"x\\\"": false,
		"a; x=": false, "a; x=y z": false, "a,": true, "": false, "a; x=\"\"": false, "a; x=\"ab\\": false,
		"a; x=\"x": false, ";": false,
	} {
		var strings, bytes offer.Extensions
		if !strings.Add(",") || !bytes.Add([]byte(", ")) {
			t.Fatal("empty fragment")
		}
		if (strings.Add(value) && strings.Complete()) != want || (bytes.Add([]byte(value)) && bytes.Complete()) != want {
			t.Errorf("offer %q want %v", value, want)
		}
	}
}
