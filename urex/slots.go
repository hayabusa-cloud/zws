// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux

package urex

import "math/bits"

// Up to 64 slots fit in the root. Larger bindings keep two levels
// below it. Each summary bit selects a nonempty word at the next level.
type sessionSlots struct {
	words, groups []uint64
	root          uint64
	limit         int
}

func newSessionSlots(n int) sessionSlots {
	if n <= 64 {
		return sessionSlots{limit: n}
	}
	words := (n + 63) / 64
	storage := make([]uint64, words+(words+63)/64)
	return sessionSlots{words: storage[:words], groups: storage[words:], limit: n}
}

func (p *sessionSlots) add(i int) {
	if p.words == nil {
		p.root |= 1 << i
		return
	}
	w, g := i/64, i/4096
	p.words[w] |= 1 << (i % 64)
	p.groups[g] |= 1 << (w % 64)
	p.root |= 1 << g
}

func (p *sessionSlots) remove(i int) {
	if p.words == nil {
		p.root &^= 1 << i
		return
	}
	w, g := i/64, i/4096
	p.words[w] &^= 1 << (i % 64)
	if p.words[w] == 0 {
		p.groups[g] &^= 1 << (w % 64)
		if p.groups[g] == 0 {
			p.root &^= 1 << g
		}
	}
}

func (p *sessionSlots) next(i int) int {
	if p.words == nil {
		if rest := p.root >> i; rest != 0 {
			return i + bits.TrailingZeros64(rest)
		}
		return -1
	}
	return p.nextLarge(i)
}

// Start with the remainder of the current word. Only consult a higher
// level when the current one has no successor.
func (p *sessionSlots) nextLarge(i int) int {
	w := i / 64
	if offset := i % 64; offset != 0 {
		if rest := p.words[w] >> offset; rest != 0 {
			return i + bits.TrailingZeros64(rest)
		}
		w++
	}
	g := w / 64
	if offset := w % 64; offset != 0 {
		if rest := p.groups[g] >> offset; rest != 0 {
			w += bits.TrailingZeros64(rest)
			return 64*w + bits.TrailingZeros64(p.words[w])
		}
		g++
	}
	rest := p.root >> g
	if rest == 0 {
		return -1
	}
	g += bits.TrailingZeros64(rest)
	w = 64*g + bits.TrailingZeros64(p.groups[g])
	return 64*w + bits.TrailingZeros64(p.words[w])
}

// Read the successor after the callback. It can open a session ahead
// of the cursor in the same pass.
func (p *sessionSlots) each(yield func(int) bool) {
	for i := p.next(0); i >= 0; i = p.next(i + 1) {
		if !yield(i) {
			return
		}
	}
}

// Prefer the lowest reusable slot, skipping whole words of live sessions.
func (p *sessionSlots) vacant(yield func(int) bool) {
	words := p.words
	if words == nil {
		words = []uint64{p.root}
	}
	for w, live := range words {
		for free := ^live; free != 0; free &= free - 1 {
			i := 64*w + bits.TrailingZeros64(free)
			if i >= p.limit || !yield(i) {
				return
			}
		}
	}
}
