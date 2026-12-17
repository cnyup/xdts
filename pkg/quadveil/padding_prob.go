package quadveil

const probOne = uint64(1) << 32

func (r *sudokuRand) paddingThreshold(pMin, pMax int) uint64 {
	min := uint64(pMin) * probOne / 100
	max := uint64(pMax) * probOne / 100
	if max <= min {
		return min
	}
	u := uint64(r.Uint32())
	return min + (u * (max - min) >> 32)
}
