package quadveil

import (
	"fmt"
	"math/bits"
	"slices"
	"strings"
)

type byteLayout struct {
	name        string
	paddingPool []byte

	hintIdx    [256]uint8 // pos<<2|val for a hint byte, poisonHint for a hint-class byte no encoder emits, notHint otherwise
	encodeHint [4][16]byte
}

const (
	// poisonHint indexes an all-zero set: a hint-class byte no encoder emits,
	// which keeps the stream from ever decoding.
	poisonHint = 64
	notHint    = 0x80
)

// indexHints derives hintIdx from encodeHint; aliases lists hint-class wire
// bytes that encodeHint never produces.
func (l *byteLayout) indexHints(aliases ...byte) {
	for i := range l.hintIdx {
		l.hintIdx[i] = notHint
	}
	for _, b := range aliases {
		l.hintIdx[b] = poisonHint
	}
	for val := range l.encodeHint {
		for pos, b := range l.encodeHint[val] {
			l.hintIdx[b] = uint8(pos<<2 | val)
		}
	}
}

func (l *byteLayout) hintByte(val, pos byte) byte {
	return l.encodeHint[val&0x03][pos&0x0F]
}

// resolveLayout picks the byte layout.
// ASCII always wins if requested. Custom patterns are ignored when ASCII is preferred.
func (o *options) resolveLayout() (*byteLayout, error) {
	layout := &byteLayout{}
	switch strings.ToLower(strings.TrimSpace(o.mode)) {
	case "ascii", "prefer_ascii":
		layout.initializeASCII()
		return layout, nil
	case "entropy", "prefer_entropy", "":
		// fallback to entropy unless a custom pattern is provided
	default:
		return nil, fmt.Errorf("quadveil: invalid mode %q", o.mode)
	}

	if strings.TrimSpace(o.customPattern) != "" {
		if err := layout.initializeCustom(o.customPattern); err != nil {
			return nil, err
		}
	} else {
		layout.initializeEntropy()
	}
	return layout, nil
}

func (layout *byteLayout) initializeASCII() {
	padding := make([]byte, 0, 32)
	for i := range 32 {
		padding = append(padding, byte(0x20+i))
	}

	*layout = byteLayout{
		name:        "ascii",
		paddingPool: padding,
	}

	for val := range 4 {
		for pos := range 16 {
			b := byte(0x40 | (byte(val) << 4) | byte(pos))
			if b == 0x7F {
				b = '\n'
			}
			layout.encodeHint[val][pos] = b
		}
	}
	// Non-emitted bytes in the hint class must fail decoding.
	var aliases []byte
	for b := range 256 {
		if byte(b)&0x40 != 0 {
			aliases = append(aliases, byte(b))
		}
	}
	layout.indexHints(aliases...)
}

func (layout *byteLayout) initializeEntropy() {
	padding := make([]byte, 0, 16)
	for i := range 8 {
		padding = append(padding, byte(0x80+i))
		padding = append(padding, byte(0x10+i))
	}

	*layout = byteLayout{
		name:        "entropy",
		paddingPool: padding,
	}

	for val := range 4 {
		for pos := range 16 {
			layout.encodeHint[val][pos] = (byte(val) << 5) | byte(pos)
		}
	}
	layout.indexHints()
}

func (layout *byteLayout) initializeCustom(pattern string) error {
	cleaned := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(pattern), " ", ""))
	if len(cleaned) != 8 {
		return fmt.Errorf("custom table must have 8 symbols, got %d", len(cleaned))
	}

	var xBits, pBits, vBits []uint8
	for i, c := range cleaned {
		bit := uint8(7 - i)
		switch c {
		case 'x':
			xBits = append(xBits, bit)
		case 'p':
			pBits = append(pBits, bit)
		case 'v':
			vBits = append(vBits, bit)
		default:
			return fmt.Errorf("invalid char %q in custom table", c)
		}
	}

	if len(xBits) != 2 || len(pBits) != 2 || len(vBits) != 4 {
		return fmt.Errorf("custom table must contain exactly 2 x, 2 p, 4 v")
	}

	xMask := byte(0)
	for _, b := range xBits {
		xMask |= 1 << b
	}

	encodeBits := func(val, pos byte, dropX int) byte {
		var out byte
		out |= xMask
		if dropX >= 0 {
			out &^= 1 << xBits[dropX]
		}
		if (val & 0x02) != 0 {
			out |= 1 << pBits[0]
		}
		if (val & 0x01) != 0 {
			out |= 1 << pBits[1]
		}
		for i, bit := range vBits {
			if (pos>>(3-uint8(i)))&0x01 == 1 {
				out |= 1 << bit
			}
		}
		return out
	}

	paddingSet := make(map[byte]struct{})
	var padding []byte
	for drop := range xBits {
		for val := range 4 {
			for pos := range 16 {
				b := encodeBits(byte(val), byte(pos), drop)
				if bits.OnesCount8(b) >= 5 {
					if _, ok := paddingSet[b]; !ok {
						paddingSet[b] = struct{}{}
						padding = append(padding, b)
					}
				}
			}
		}
	}
	slices.Sort(padding)
	if len(padding) == 0 {
		return fmt.Errorf("custom table produced empty padding pool")
	}

	*layout = byteLayout{
		name:        fmt.Sprintf("custom(%s)", cleaned),
		paddingPool: padding,
	}

	for val := range 4 {
		for pos := range 16 {
			layout.encodeHint[val][pos] = encodeBits(byte(val), byte(pos), -1)
		}
	}
	layout.indexHints()

	return nil
}
