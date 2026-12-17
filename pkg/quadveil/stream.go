// SPDX-License-Identifier: GPL-3.0-or-later

package quadveil

import (
	"errors"
	"io"
	"sync"
)

// EncryptWriter encodes plaintext as it is written. Each Write is serialized
// and sent immediately in bounded batches. It requires no Flush and does not
// close its destination. A failed Write makes the writer unusable: later
// non-empty writes return the same error without writing more bytes.
type EncryptWriter struct {
	mu               sync.Mutex
	dst              io.Writer
	table            *table
	rng              *sudokuRand
	paddingThreshold uint64
	writeBuf         []byte
	err              error
}

// NewEncryptWriter creates a writer with independent random and padding state.
// A nil destination or an uninitialized Cipher produces a writer that returns
// io.ErrClosedPipe on non-empty writes.
func (c *Cipher) NewEncryptWriter(dst io.Writer) *EncryptWriter {
	if !c.ready() || dst == nil {
		return &EncryptWriter{}
	}
	rng := &sudokuRand{}
	rng.seed()
	return &EncryptWriter{
		dst:              dst,
		table:            c.table,
		rng:              rng,
		paddingThreshold: rng.paddingThreshold(c.paddingMin, c.paddingMax),
	}
}

// Write encodes p without modifying it. The count is in plaintext bytes.
// If an encoded batch is only partially written, that batch is not counted
// and the writer retains the error because the wire stream is incomplete.
func (w *EncryptWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w == nil || w.dst == nil || w.table == nil || w.rng == nil {
		return 0, io.ErrClosedPipe
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return 0, w.err
	}
	var n int
	n, w.err = w.writePayload(p)
	return n, w.err
}

// DecryptReader decodes a continuous Sudoku stream. It preserves incomplete
// clue groups across Read calls and reports truncated groups at EOF. A single
// goroutine should read each instance. It does not close its source.
type DecryptReader struct {
	table     *table
	reader    wireReader
	hintBuf   [3]uint8
	hintCount int
	err       error
}

// NewDecryptReader creates an independent decoder for src. Its input may be
// split at any byte boundary, including inside a four-clue puzzle.
func (c *Cipher) NewDecryptReader(src io.Reader) *DecryptReader {
	if !c.ready() {
		return &DecryptReader{}
	}
	return &DecryptReader{table: c.table, reader: wireReader{src: src}}
}

// Read writes decoded plaintext to p. Valid bytes may accompany a later
// decoding error. EOF with one to three remaining clues is io.ErrUnexpectedEOF.
func (r *DecryptReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r == nil || r.table == nil || r.table.layout == nil || r.reader.src == nil {
		return 0, io.ErrClosedPipe
	}
	if r.err != nil {
		return 0, r.err
	}
	for {
		chunk, err := r.reader.peek()
		if len(chunk) > 0 {
			n, consumed, decodeErr := r.decodePayload(p, chunk)
			r.reader.discard(consumed)
			if decodeErr != nil {
				r.err = decodeErr
				r.reader.release()
				return n, decodeErr
			}
			if n > 0 {
				return n, nil
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) && r.hintCount != 0 {
				err = io.ErrUnexpectedEOF
			}
			r.err = err
			return 0, err
		}
	}
}

// EncryptStream copies plaintext from src through an EncryptWriter to dst.
// It returns the number of plaintext bytes written and leaves both I/O objects
// open. Working buffers stay bounded regardless of stream length.
func (c *Cipher) EncryptStream(dst io.Writer, src io.Reader) (int64, error) {
	if !c.ready() || dst == nil || src == nil {
		return 0, io.ErrClosedPipe
	}
	return io.Copy(c.NewEncryptWriter(dst), src)
}

// DecryptStream copies decoded plaintext from src to dst. It returns the
// number of plaintext bytes written, propagates I/O or decoding errors, and
// leaves both I/O objects open.
func (c *Cipher) DecryptStream(dst io.Writer, src io.Reader) (int64, error) {
	if !c.ready() || dst == nil || src == nil {
		return 0, io.ErrClosedPipe
	}
	return io.Copy(dst, c.NewDecryptReader(src))
}

var (
	_ io.Writer = (*EncryptWriter)(nil)
	_ io.Reader = (*DecryptReader)(nil)
)
