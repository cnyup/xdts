package quadveil

const hintPositionsCount = 1820 // 16 choose 4

// hintPositions lists every set of four grid cells in a fixed order; the order
// is the order of a byte's puzzles in its encode table.
var hintPositions = buildHintPositions()

func buildHintPositions() [][4]byte {
	positions := make([][4]byte, 0, hintPositionsCount)
	for a := range 13 {
		for b := a + 1; b < 14; b++ {
			for c := b + 1; c < 15; c++ {
				for d := c + 1; d < 16; d++ {
					positions = append(positions, [4]byte{byte(a), byte(b), byte(c), byte(d)})
				}
			}
		}
	}
	return positions
}
