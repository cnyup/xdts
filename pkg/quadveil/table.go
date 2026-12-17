package quadveil

import (
	"errors"
	"math/bits"
)

// ErrInvalidPuzzle reports a four-clue group that has no unique byte mapping.
var ErrInvalidPuzzle = errors.New("quadveil: invalid puzzle")

type table struct {
	layout *byteLayout

	// puzzles[puzzleStart[b]:puzzleStart[b+1]] are the puzzles of plaintext byte
	// b, each its four hint bytes in grid-cell order, first hint lowest.
	puzzleStart [257]uint32
	puzzles     []uint32

	// hintSets[pos<<2|val] holds bit k when the k-th shuffled grid has val at
	// pos. Four hints identify a plaintext byte exactly when their sets share a
	// single grid, and that grid's rank is the byte.
	hintSets [128][5]uint64
}

func (t *table) initialize(key string) {
	t.puzzles = make([]uint32, 0, 24<<10)
	grids := gridTemplates.shuffled(key)
	for k, g := range grids {
		for pos, val := range g {
			t.hintSets[pos<<2|int(val-1)][k>>6] |= 1 << (k & 63)
		}
	}

	for byteVal := range 256 {
		t.puzzleStart[byteVal] = uint32(len(t.puzzles))
		g := &grids[byteVal]
		for _, positions := range hintPositions {
			var hints [4]uint8
			for i, pos := range positions {
				hints[i] = pos<<2 | (g[pos] - 1)
			}
			if got, ok := t.decodeHints(hints[0], hints[1], hints[2], hints[3]); !ok || got != byte(byteVal) {
				continue
			}
			var puzzle uint32
			for i, pos := range positions {
				puzzle |= uint32(t.layout.hintByte(g[pos]-1, pos)) << (8 * i)
			}
			t.puzzles = append(t.puzzles, puzzle)
		}
	}
	t.puzzleStart[256] = uint32(len(t.puzzles))
}

// decodeHints returns the plaintext byte whose puzzle is exactly these four
// hint indexes (pos<<2|val, or poisonHint).
func (t *table) decodeHints(a, b, c, d uint8) (byte, bool) {
	sa, sb, sc, sd := &t.hintSets[a&127], &t.hintSets[b&127], &t.hintSets[c&127], &t.hintSets[d&127]
	r0 := sa[0] & sb[0] & sc[0] & sd[0]
	r1 := sa[1] & sb[1] & sc[1] & sd[1]
	r2 := sa[2] & sb[2] & sc[2] & sd[2]
	r3 := sa[3] & sb[3] & sc[3] & sd[3]
	r4 := sa[4] & sb[4] & sc[4] & sd[4]

	// Exactly one shared grid, and it must be one of the 256 that carry a byte.
	multi := r0&(r0-1) | r1&(r1-1) | r2&(r2-1) | r3&(r3-1) | r4
	var nonEmpty uint64
	word := 0
	if r1 != 0 {
		nonEmpty++
		word = 64
	}
	if r2 != 0 {
		nonEmpty++
		word = 128
	}
	if r3 != 0 {
		nonEmpty++
		word = 192
	}
	if r0 != 0 {
		nonEmpty++
	}
	rank := word + bits.TrailingZeros64(r0|r1|r2|r3)
	return byte(rank), multi|(nonEmpty^1) == 0
}
