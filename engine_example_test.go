// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package zws_test

import (
	"fmt"
	"io"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/zws"
)

func ExampleNewConn() {
	c, err := zws.NewConn(zws.ServerRole, zws.Options{
		AssemblyBytes: 4096,
		OnMessage: func(_ *zws.Conn, m zws.Message) {
			fmt.Println(string(m.Payload))
		},
	})
	if err != nil {
		panic(err)
	}
	for _, input := range [][]byte{
		{0x81, 0x82, 1, 2},
		{3, 4, 'h' ^ 1, 'i' ^ 2},
	} {
		for len(input) > 0 {
			n, err := c.Input(input, 1)
			input = input[n:]
			if err == iox.ErrWouldBlock {
				break
			}
			if err != nil && err != iox.ErrMore {
				panic(err)
			}
		}
	}
	// Output: hi
}

func ExampleConn_Send() {
	c, err := zws.NewConn(zws.ServerRole, zws.Options{})
	if err != nil {
		panic(err)
	}
	ticket, err := c.Send(zws.OpText, []byte("hello"))
	if err != nil {
		panic(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		panic(err)
	}
	if err := out.Accept(); err != nil {
		panic(err)
	}

	// The transport wrote the two-byte header and "he" before blocking.
	if err := out.Advance(4, iox.ErrWouldBlock); err != iox.ErrWouldBlock {
		panic(err)
	}
	result, _ := ticket.Observe()
	fmt.Println(result.WireWritten, result.Written, result.Done)

	// When the transport becomes writable, continue from the same output.
	fmt.Println(string(out.Bytes()))
	if err := out.Settle(len(out.Bytes()), nil); err != nil {
		panic(err)
	}
	result, _ = ticket.Observe()
	fmt.Println(result.WireWritten, result.Written, result.Done)
	if err := ticket.Return(); err != nil {
		panic(err)
	}
	// Output:
	// 4 2 false
	// llo
	// 7 5 true
}

// A completed write occupies its command slot until the ticket is returned.
func ExampleTicket_Return() {
	c, err := zws.NewConn(zws.ServerRole, zws.Options{Commands: 1})
	if err != nil {
		panic(err)
	}
	// Simulate a transport that writes one complete frame at a time.
	write := func(t zws.Ticket) {
		out, err := c.NextOutput()
		if err != nil {
			panic(err)
		}
		if err := out.Accept(); err != nil {
			panic(err)
		}
		if err := out.Advance(len(out.Bytes()), nil); err != nil {
			panic(err)
		}
		r, _ := t.Observe()
		if r.Err != nil {
			panic(r.Err)
		}
		fmt.Printf("wrote %d payload bytes\n", r.Written)
	}

	first, err := c.Send(zws.OpText, []byte("first"))
	if err != nil {
		panic(err)
	}
	write(first)

	payload := []byte("second")
	second, err := c.Send(zws.OpText, payload)
	if iox.IsWouldBlock(err) {
		fmt.Println("queue full")
		if err := first.Return(); err != nil {
			panic(err)
		}
		// Only the second message needs a retry.
		second, err = c.Send(zws.OpText, payload)
	}
	if err != nil {
		panic(err)
	}
	write(second)
	if err := second.Return(); err != nil {
		panic(err)
	}
	// Output:
	// wrote 5 payload bytes
	// queue full
	// wrote 6 payload bytes
}

// A deadline can close the connection while the transport still holds a frame.
func ExampleTicket_Observe() {
	c, err := zws.NewConn(zws.ServerRole, zws.Options{
		OnClose: func(_ *zws.Conn, err error) {
			fmt.Println("OnClose", err)
		},
		OnComplete: func(t zws.Ticket) {
			r, _ := t.Observe()
			fmt.Printf("OnComplete %d wire bytes, %d payload bytes, %v\n", r.WireWritten, r.Written, r.Err)
			if err := t.Return(); err != nil {
				panic(err)
			}
		},
	})
	if err != nil {
		panic(err)
	}
	ticket, err := c.Send(zws.OpText, []byte("hello"))
	if err != nil {
		panic(err)
	}
	out, err := c.NextOutput()
	if err != nil {
		panic(err)
	}
	if err := out.Accept(); err != nil {
		panic(err)
	}

	// Send copied the input. The transport still owns the write.
	c.Abort(zws.ErrDeadline)
	r, _ := ticket.Observe()
	fmt.Printf("input released %t, write done %t\n", r.Released, r.Done)

	// The transport releases the frame after writing the header and "he".
	if err := out.Settle(4, io.ErrClosedPipe); err != nil {
		panic(err)
	}
	// Output:
	// OnClose zws: deadline expired
	// input released true, write done false
	// OnComplete 4 wire bytes, 2 payload bytes, io: read/write on closed pipe
}
