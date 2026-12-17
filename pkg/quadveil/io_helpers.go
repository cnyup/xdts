// SPDX-License-Identifier: GPL-3.0-or-later

package quadveil

import "io"

func (w *EncryptWriter) writeFull(p []byte) error {
	for len(p) > 0 {
		n, err := w.dst.Write(p)
		if n < 0 || n > len(p) {
			return io.ErrShortWrite
		}
		p = p[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
