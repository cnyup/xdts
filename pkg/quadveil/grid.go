package quadveil

import (
	"crypto/sha256"
	"encoding/binary"
	"math/rand"
	"slices"
	"sync"
)

// grid is one filled 4x4 sudoku grid, row-major, values 1..4.
type grid [16]uint8

// gridCatalog owns the immutable grid templates and their initialization state.
type gridCatalog struct {
	once  sync.Once
	grids []grid
}

var gridTemplates gridCatalog

// shuffled orders every grid by a key-seeded shuffle: position k in the
// result is the grid of plaintext byte k, and the 32 trailing grids encode
// nothing. The math/rand v1 stream is part of the wire contract.
func (c *gridCatalog) shuffled(key string) []grid {
	c.once.Do(func() { c.grids = generateAllGrids() })
	sum := sha256.Sum256([]byte(key))
	rng := rand.New(rand.NewSource(int64(binary.BigEndian.Uint64(sum[:8]))))
	grids := slices.Clone(c.grids)
	rng.Shuffle(len(grids), func(i, j int) {
		grids[i], grids[j] = grids[j], grids[i]
	})
	return grids
}

// generateAllGrids enumerates every valid 4x4 sudoku grid in a fixed order;
// the order is part of the table-seeding contract.
func generateAllGrids() []grid {
	var grids []grid
	var g grid
	var backtrack func(int)

	backtrack = func(idx int) {
		if idx == 16 {
			grids = append(grids, g)
			return
		}
		row, col := idx/4, idx%4
		br, bc := (row/2)*2, (col/2)*2
		for num := uint8(1); num <= 4; num++ {
			valid := true
			for i := range 4 {
				if g[row*4+i] == num || g[i*4+col] == num {
					valid = false
					break
				}
			}
			if valid {
				for r := range 2 {
					for c := range 2 {
						if g[(br+r)*4+(bc+c)] == num {
							valid = false
							break
						}
					}
				}
			}
			if valid {
				g[idx] = num
				backtrack(idx + 1)
				g[idx] = 0
			}
		}
	}
	backtrack(0)
	return grids
}
