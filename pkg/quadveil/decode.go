package quadveil

// decodeWindow bounds how many wire bytes the decoder compacts at a time.
const decodeWindow = 256

// decodePayload writes complete decoded bytes to p and retains at most three
// hints between calls. Its work is bounded by the input and output windows.
func (r *DecryptReader) decodePayload(p, chunk []byte) (outN, consumed int, err error) {
	hintIdx := &r.table.layout.hintIdx
	hintBuf, hintCount := &r.hintBuf, &r.hintCount
	var hints [512]uint8

	for consumed < len(chunk) && outN < len(p) {
		window := min(len(chunk)-consumed, decodeWindow, 4*(len(p)-outN)+3-*hintCount)
		k := copy(hints[:], hintBuf[:*hintCount])
		for _, b := range chunk[consumed : consumed+window] {
			idx := hintIdx[b]
			hints[k&511] = idx
			k += int(idx>>7) ^ 1
		}
		consumed += window

		groups := k / 4
		for i := range groups {
			h := (*[4]uint8)(hints[4*i:])
			val, ok := r.table.decodeHints(h[0], h[1], h[2], h[3])
			if !ok {
				*hintCount = 0
				return outN, consumed, ErrInvalidPuzzle
			}
			p[outN] = val
			outN++
		}
		*hintCount = copy(hintBuf[:], hints[4*groups:k])
	}
	return outN, consumed, nil
}
