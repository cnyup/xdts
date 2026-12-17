package quadveil

import "math"

const maxEncodedWriteSize = 32 * 1024

// writePayload bounds retained storage even for arbitrarily large Writes.
// Fill the remaining space with complete payload bytes, then send that buffer.
// Padding at the end belongs to the caller's Write, never to an internal batch.
func (w *EncryptWriter) writePayload(p []byte) (int, error) {
	threshold := w.paddingThreshold
	maxExpansion := maxPaddedExpansion
	if threshold == 0 {
		maxExpansion = 4
	}
	needed := min(min(len(p), maxEncodedWriteSize)*maxExpansion+encodeSlack, maxEncodedWriteSize)
	w.growWriteBuf(needed)
	out := w.writeBuf[:0]
	defer func() { w.releaseWriteBuf(out) }()
	total, buffered := 0, 0
	for len(p) > 0 {
		n := min(len(p), (cap(out)-len(out)-encodeSlack)/maxExpansion)
		if n == 0 {
			if err := w.writeEncoded(out); err != nil {
				return total, err
			}
			total += buffered
			buffered = 0
			out = out[:0]
			continue
		}
		out = w.appendPayload(out, p[:n])
		buffered += n
		p = p[n:]
	}
	if threshold != 0 {
		draw := w.rng.Uint64()
		if draw&math.MaxUint32 < threshold {
			pool := w.table.layout.paddingPool
			out = append(out, pool[(draw>>32)*uint64(len(pool))>>32])
		}
	}
	if err := w.writeEncoded(out); err != nil {
		return total, err
	}
	return total + buffered, nil
}

// retainedWriteBytes is the encode buffer a writer keeps between writes.
// Larger encodes borrow a pooled buffer for the duration of one Write.
const retainedWriteBytes = 2048

// growWriteBuf prepares an empty buffer with room for need bytes, borrowed from
// bufferPool when need exceeds what a writer may retain.
func (w *EncryptWriter) growWriteBuf(need int) {
	if cap(w.writeBuf) >= need {
		w.writeBuf = w.writeBuf[:0]
		return
	}
	if need <= retainedWriteBytes {
		w.writeBuf = make([]byte, 0, need)
		return
	}
	w.writeBuf = bufferPool.get()[:0]
}

// releaseWriteBuf keeps a small buffer for the next Write and returns a pooled
// one.
func (w *EncryptWriter) releaseWriteBuf(buf []byte) {
	if cap(buf) <= retainedWriteBytes {
		w.writeBuf = buf[:0]
		return
	}
	bufferPool.put(buf)
	w.writeBuf = nil
}

// writeEncoded sends slices of the encoded buffer in bounded writes, without
// copying, padding or adding framing.
func (w *EncryptWriter) writeEncoded(p []byte) error {
	for len(p) > 0 {
		n := min(len(p), maxEncodedWriteSize)
		if err := w.writeFull(p[:n]); err != nil {
			return err
		}
		p = p[n:]
	}
	return nil
}
