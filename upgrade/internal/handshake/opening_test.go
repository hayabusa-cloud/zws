// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package handshake_test

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"code.hybscloud.com/zws/internal/testalloc"
	"code.hybscloud.com/zws/upgrade/internal/handshake"
)

const request = "GET /chat/%20?room=2 HTTP/1.1\r\nHost: example.org:443\r\nuPgrade: h2c/1, Websocket\r\nConnection: keep-alive\r\nConnection: ,UPGRADE,\r\nOrigin: https://example.org\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: game, audio\r\nSec-WebSocket-Protocol:\tchat \r\nCookie: id=42\r\nContent-Length: 0\r\n\r\n"
const switching = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"

func TestEverySplit(t *testing.T) {
	p := []byte(request + "\x81\x02hi")
	o := handshake.New(len(request))
	for cut := 0; cut < len(request); cut++ {
		o.Reset()
		n, status := o.Read(p[:cut])
		if n != cut || status != handshake.Incomplete {
			t.Fatal(cut, n, status)
		}
		n, status = o.Read(p[cut:])
		r := o.Request
		if status != handshake.Valid || n+cut != len(request) || string(r.Target) != "/chat/%20?room=2" || string(r.Host) != "example.org:443" || string(r.Origin) != "https://example.org" {
			t.Fatal(cut, n, status, r)
		}
		if !r.Offers("game") || !r.Offers("chat") || !r.Offers("audio") || r.Offers("Chat") || r.Offers("cha") || r.Offers("") {
			t.Fatal("protocol selection")
		}
		cookie := ""
		for k, v := range r.Fields {
			if cap(k) != len(k) || cap(v) != len(v) {
				t.Fatal("borrowed suffix")
			}
			if string(k) == "Cookie" {
				cookie = string(v)
				break
			}
		}
		if cookie != "id=42" {
			t.Fatal(cookie)
		}
		reply, status := o.Prepare(status, "chat")
		if status != handshake.Valid || string(reply) != switching+"Sec-WebSocket-Protocol: chat\r\n\r\n" || string(o.Protocol) != "chat" || cap(o.Protocol) != 4 {
			t.Fatal(cut, status, string(reply))
		}
	}
	if string(p) != request+"\x81\x02hi" {
		t.Fatal("modified input")
	}
}

func TestRequestProfile(t *testing.T) {
	const bad = handshake.BadRequest
	const good = handshake.Valid
	o := handshake.New(4096)
	for _, tc := range []struct {
		from, to string
		want     handshake.Status
	}{
		{"GET", "POST", bad}, {"HTTP/1.1", "HTTP/1.0", bad}, {" /chat", " http://example.org/chat", bad},
		{"%20", "%2g", bad}, {"%20?room=2", "%", bad}, {"%20", "%20#frag", bad}, {"%20", "%", bad},
		{"Host: example.org:443\r\n", "", bad}, {"Host:", "Host: x\r\nHost:", bad}, {"Host:", "Host :", bad},
		{"example.org:443", "", bad}, {"example.org:443", "@host", bad}, {"example.org:443", "x:", bad},
		{"example.org:443", ":80", bad}, {"example.org:443", "x:65536", bad}, {"example.org:443", "x:ab", bad},
		{"example.org:443", "[::1]:8080", good}, {"example.org:443", "[::1]", good}, {"example.org:443", "[::1", bad},
		{"example.org:443", "[127.0.0.1]", bad}, {"example.org:443", "[::1%a]", bad}, {"example.org:443", "[::1]a", bad},
		{"\r\nHost", "\nHost", bad}, {"Cookie:", "Cookie", bad}, {"Cookie:", " Cookie:", bad},
		{"id=42", "x\x7f", bad}, {"id=42", "x\ry", bad}, {"id=42", "x\n", bad}, {"Cookie: id=42", "Cookie:", good},
		{"Origin:", "Origin: x\r\nOrigin:", bad}, {"Origin: https://example.org", "Origin:", bad},
		{"Origin: https://example.org\r\n", "", good}, {"Websocket", "different", bad}, {"h2c/1", "h2c/", bad},
		{"h2c/1", ",", good}, {"keep-alive", "Close", bad}, {"UPGRADE", "not-upgrade", bad},
		{"UPGRADE", "other token", bad}, {"Version: 13", "Version: 12", handshake.Version},
		{"Version: 13", "Version:", bad}, {"Version:", "Version: 13\r\nSec-WebSocket-Version:", bad},
		{"Sec-WebSocket-Key", "Other", bad}, {"Sec-WebSocket-Key", "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Key", bad},
		{"ZQ==", "ZR==", bad}, {"ZQ==", "!!==", bad}, {"ZQ==", "ZQxx", bad},
		{"audio", "fo o", bad}, {"game,", ",", good}, {"game,", "chat,", bad}, {"game,", "x/,", bad},
		{"Content-Length: 0", "Content-Length: 1", bad}, {"Content-Length:", "Content-Length: 0\r\nContent-Length:", bad},
		{"Content-Length: 0", "Transfer-Encoding: chunked", bad}, {"Content-Length: 0", "Expect: 100-continue", bad},
	} {
		o.Reset()
		input := strings.Replace(request, tc.from, tc.to, 1)
		if _, status := o.Read([]byte(input)); status != tc.want {
			t.Errorf("%q -> %q got %d want %d", tc.from, tc.to, status, tc.want)
		}
	}
	o = handshake.New(len(request) - 1)
	if n, status := o.Read([]byte(request)); status != handshake.TooLarge || n != len(request)-1 {
		t.Fatal(n, status)
	}
	for _, tc := range []struct {
		status handshake.Status
		prefix string
	}{
		{bad, "HTTP/1.1 400 Bad Request"}, {handshake.TooLarge, "HTTP/1.1 431"}, {handshake.Forbidden, "HTTP/1.1 403"},
		{handshake.Version, "HTTP/1.1 400 Bad Request\r\nSec-WebSocket-Version: 13"},
	} {
		p, status := o.Prepare(tc.status, "")
		if status != tc.status || !bytes.HasPrefix(p, []byte(tc.prefix)) || !bytes.HasSuffix(p, []byte("Connection: close\r\nContent-Length: 0\r\n\r\n")) {
			t.Fatal(status, string(p))
		}
	}
}

func TestSelection(t *testing.T) {
	o := handshake.New(4096)
	for _, name := range []string{"", "chat", "Chat", "unknown", "chat\r\nX: a", strings.Repeat("p", 1024), strings.Repeat("p", 1025)} {
		o.Reset()
		input := strings.Replace(request, "game,", strings.Repeat("p", 1025)+","+strings.Repeat("p", 1024)+",", 1)
		_, status := o.Read([]byte(input))
		if status != handshake.Valid {
			t.Fatal(status)
		}
		reply, status := o.Prepare(status, name)
		if name == "" {
			if string(reply) != switching+"\r\n" || o.Protocol != nil {
				t.Fatal(string(reply))
			}
		} else if name == "chat" || len(name) == 1024 {
			if status != handshake.Valid || string(o.Protocol) != name {
				t.Fatal(status, len(name))
			}
		} else if status != handshake.BadRequest || o.Protocol != nil {
			t.Fatal(name)
		}
	}
}

func FuzzOpening(f *testing.F) {
	f.Add([]byte(request), uint16(21))
	f.Add([]byte("GET / HTTP/1.1\r\n\r\n"), uint16(1))
	f.Fuzz(func(t *testing.T, p []byte, cut uint16) {
		a, b := handshake.New(4096), handshake.New(4096)
		n, x := a.Read(p)
		i, y := b.Read(p[:min(len(p), int(cut))])
		if y == handshake.Incomplete {
			k, z := b.Read(p[i:])
			i, y = i+k, z
		}
		if n != i || x != y || n > 4096 || n > len(p) {
			t.Fatal(n, i, x, y)
		}
		if x != handshake.Incomplete {
			u, s := a.Prepare(x, "")
			v, r := b.Prepare(y, "")
			if r != s || !bytes.Equal(u, v) {
				t.Fatal("different response")
			}
		}
	})
}

func TestOpeningAllocations(t *testing.T) {
	for _, host := range []string{"example.org:443", "[2001:db8::1]:443"} {
		o := handshake.New(4096)
		p := []byte(strings.Replace(request, "example.org:443", host, 1))
		run := func() {
			o.Reset()
			_, status := o.Read(p)
			if _, s := o.Prepare(status, "chat"); s != handshake.Valid {
				panic("invalid opening")
			}
		}
		if first, reused := testalloc.Count(run); first != 0 || reused != 0 {
			t.Fatalf("host %s allocations on first use = %d, across %d reuses = %d", host, first, testalloc.Reuses, reused)
		}
	}
}

func BenchmarkOpening(b *testing.B) {
	o := handshake.New(4096)
	p := []byte(request)
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		o.Reset()
		_, status := o.Read(p)
		if _, s := o.Prepare(status, "chat"); s != handshake.Valid {
			b.Fatal(s)
		}
	}
}

func TestExtensions(t *testing.T) {
	o := handshake.New(4096)
	for offer, valid := range map[string]bool{
		"permessage-deflate; client_max_window_bits": true,
		"a; flag; k = \"a\\b\", b;c=one":             true,
		"a;=\tx":                                     false, "a; x=\"x y\"": false, "a; x=\"x\\\"": false,
		"a; x=": false, "a; x=y z": false, "a,": true, "": false,
	} {
		o.Reset()
		input := strings.Replace(request, "Cookie: id=42", "Sec-WebSocket-Extensions: "+offer, 1)
		_, status := o.Read([]byte(input))
		if (status == handshake.Valid) != valid {
			t.Errorf("offer %q got %d", offer, status)
		}
	}
}

func TestProtocolBound(t *testing.T) {
	o := handshake.New(4096)
	for _, tc := range []struct {
		names string
		want  handshake.Status
	}{
		{"p,q", handshake.Valid},
		{",", handshake.BadRequest},
		{"q,q", handshake.BadRequest},
		{names(64), handshake.Valid},
		{names(65), handshake.BadRequest},
	} {
		input := strings.Replace(request, "game, audio\r\nSec-WebSocket-Protocol:\tchat ", tc.names, 1)
		o.Reset()
		if _, status := o.Read([]byte(input)); status != tc.want {
			t.Fatal(tc.names, status)
		}
	}
}

func names(n int) string {
	var values []string
	for i := range n {
		values = append(values, strconv.Itoa(i))
	}
	return strings.Join(values, ",")
}
