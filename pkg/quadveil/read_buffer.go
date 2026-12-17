package quadveil

import "io"

const (
	// smallReadSize is the inline buffer used for the initial and short reads.
	smallReadSize = 512
	// readBufferSize is the pooled buffer size used after a full read.
	readBufferSize = 32 * 1024
)

// wireReader exposes received bytes without a second copy. It starts with an
// inline buffer, switches to a pooled buffer after a full read, and releases
// that buffer after a short read has been drained or a terminal error occurs.
type wireReader struct {
	src        io.Reader
	buf        []byte
	pooled     bool
	r, w       int
	wasFull    bool
	pendingErr error
	smallBuf   [smallReadSize]byte
}

// peek borrows every unread wire byte, reading first when there are none. It
// waits for at least one byte, never for a full buffer. The slice is valid
// until the next peek or discard.
func (wr *wireReader) peek() ([]byte, error) {
	if wr.r == wr.w {
		if err := wr.fill(); err != nil {
			return nil, err
		}
	}
	return wr.buf[wr.r:wr.w], nil
}

func (wr *wireReader) fill() error {
	if wr.pendingErr != nil {
		err := wr.pendingErr
		wr.pendingErr = nil
		wr.release()
		return err
	}
	switch {
	case wr.wasFull && !wr.pooled:
		wr.buf, wr.pooled = bufferPool.get(), true
	case wr.buf == nil:
		wr.buf = wr.smallBuf[:]
	}
	for range 100 {
		n, err := wr.src.Read(wr.buf)
		if n > 0 {
			wr.r, wr.w = 0, n
			wr.wasFull = n == len(wr.buf) && err == nil
			wr.pendingErr = err
			return nil
		}
		if err != nil {
			wr.release()
			return err
		}
	}
	wr.release()
	return io.ErrNoProgress
}

// release drops buffered bytes after a terminal read or decoding error.
func (wr *wireReader) release() {
	if wr.pooled {
		bufferPool.put(wr.buf)
	}
	wr.buf, wr.pooled = wr.smallBuf[:], false
	wr.r, wr.w, wr.wasFull = 0, 0, false
}

// discard drops n bytes peek returned. A pooled buffer goes back once it is
// drained by a read that did not fill it, since the next read may block.
func (wr *wireReader) discard(n int) {
	wr.r += n
	if wr.r == wr.w && wr.pooled && !wr.wasFull {
		bufferPool.put(wr.buf)
		wr.buf, wr.pooled = wr.smallBuf[:], false
		wr.r, wr.w = 0, 0
	}
}
