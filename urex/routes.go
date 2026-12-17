// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex

import (
	"hash/maphash"
	"math/bits"

	"code.hybscloud.com/zh2"
)

// Large bindings index parent keys by slot. Only links live here. The
// session retains the complete keys, including their generations.
// Links are one-based so zero terminates a chain.
type routes[K comparable] struct {
	seed        maphash.Seed
	heads, next []uint32
	count       int
}

func newRoutes[K comparable](n int) routes[K] {
	size := 1 << bits.Len(uint(n-1))
	storage := make([]uint32, size+n)
	return routes[K]{seed: maphash.MakeSeed(), heads: storage[:size], next: storage[size:]}
}

func (r *routes[K]) bucket(k K) int {
	return int(maphash.Comparable(r.seed, k)) & (len(r.heads) - 1)
}

func (r *routes[K]) add(k K, i int) {
	if r.heads == nil {
		return
	}
	h := r.bucket(k)
	r.next[i], r.heads[h] = r.heads[h], uint32(i+1)
	r.count++
}

func (r *routes[K]) remove(k K, i int) {
	if r.heads == nil {
		return
	}
	link := &r.heads[r.bucket(k)]
	for *link != uint32(i+1) {
		link = &r.next[*link-1]
	}
	*link = r.next[i]
	r.count--
}

func (r *routes[K]) first(k K) uint32 {
	if r.count == 0 {
		return 0
	}
	return r.heads[r.bucket(k)]
}

func (b *Binding) find(r zh2.StreamRef) *session {
	if b.streams.heads == nil {
		for live := b.occupied.root; live != 0; live &= live - 1 {
			s := &b.sessions[bits.TrailingZeros64(live)]
			if s.stream == r {
				return s
			}
		}
		return nil
	}
	for link := b.streams.first(r); link != 0; link = b.streams.next[link-1] {
		s := &b.sessions[link-1]
		if s.stream == r {
			return s
		}
	}
	return nil
}

// A published session can own the opening HEADERS and its first DATA
// simultaneously. Reserve one link for each, even at maximum capacity.
func (s *session) openingLink() int { return 2 * int(s.slot) }
func (s *session) outputLink() int  { return 2*int(s.slot) + 1 }

func (b *Binding) ticketOwner(t zh2.Ticket) *session {
	if b.tickets.heads == nil {
		for live := b.occupied.root; live != 0; live &= live - 1 {
			s := &b.sessions[bits.TrailingZeros64(live)]
			if s.opening == t || s.outputTicket == t {
				return s
			}
		}
		return nil
	}
	for link := b.tickets.first(t); link != 0; link = b.tickets.next[link-1] {
		s := &b.sessions[(link-1)/2]
		if s.opening == t || s.outputTicket == t {
			return s
		}
	}
	return nil
}
