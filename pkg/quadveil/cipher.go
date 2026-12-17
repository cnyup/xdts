// SPDX-License-Identifier: GPL-3.0-or-later

// Package quadveil provides reversible byte and stream obfuscation using Sudoku grids.
package quadveil

import (
	"bytes"
	"io"
)

// Cipher holds an immutable key-seeded Sudoku table. It is safe to share
// between goroutines. Sudoku encryption is reversible obfuscation and does
// not authenticate data; use an authenticated cipher when that is required.
type Cipher struct {
	table      *table
	paddingMin int
	paddingMax int
}

func (c *Cipher) initialize(key string, opts ...Option) error {
	var cfg options
	if err := cfg.apply(opts...); err != nil {
		return err
	}
	layout, err := cfg.resolveLayout()
	if err != nil {
		return err
	}
	c.table = &table{layout: layout}
	c.table.initialize(key)
	c.paddingMin, c.paddingMax = cfg.paddingMin, cfg.paddingMax
	return nil
}

// Encrypt encodes a complete byte slice using fresh random state.
// It leaves plaintext unchanged and returns nil output on failure.
func (c *Cipher) Encrypt(plaintext []byte) ([]byte, error) {
	if !c.ready() {
		return nil, io.ErrClosedPipe
	}
	var encoded bytes.Buffer
	if _, err := c.NewEncryptWriter(&encoded).Write(plaintext); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}

// Decrypt decodes a complete Sudoku byte slice without modifying it.
// Incomplete clue groups return io.ErrUnexpectedEOF; invalid puzzles return
// ErrInvalidPuzzle. Any failure discards the partial output.
func (c *Cipher) Decrypt(encoded []byte) ([]byte, error) {
	if !c.ready() {
		return nil, io.ErrClosedPipe
	}
	plaintext, err := io.ReadAll(c.NewDecryptReader(bytes.NewReader(encoded)))
	if err != nil {
		return nil, err
	}
	return plaintext, nil
}

func (c *Cipher) ready() bool {
	return c != nil && c.table != nil && c.table.layout != nil
}

// New builds a Cipher using the entropy layout without padding by default.
// WithMode, WithCustomPattern and WithPadding override these defaults. Options
// are applied in order and nil options are ignored; final settings are validated
// before the table is built. Both endpoints must use the same key, mode and
// pattern. Padding affects only encoding and may differ between endpoints.
func New(key string, opts ...Option) (*Cipher, error) {
	c := &Cipher{}
	if err := c.initialize(key, opts...); err != nil {
		return nil, err
	}
	return c, nil
}
