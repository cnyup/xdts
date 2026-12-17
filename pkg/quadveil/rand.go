package quadveil

import (
	crypto_rand "crypto/rand"
	"encoding/binary"
	"math/bits"
	"time"
)

// sudokuRand is a wyrand generator. Its state advances by a constant, so draws
// do not depend on each other's results and the encoder can overlap them.
type sudokuRand struct {
	state uint64
}

func (r *sudokuRand) seed() {
	seed := time.Now().UnixNano()
	var seedBytes [8]byte
	if _, err := crypto_rand.Read(seedBytes[:]); err == nil {
		seed = int64(binary.BigEndian.Uint64(seedBytes[:]))
	}
	r.state = uint64(seed)
}

// Uint64 returns the next 64 random bits.
func (r *sudokuRand) Uint64() uint64 {
	var out uint64
	r.state, out = wyNext(r.state)
	return out
}

// Uint32 returns the next 32 random bits.
func (r *sudokuRand) Uint32() uint32 {
	return uint32(r.Uint64() >> 32)
}

// wyNext is the generator step as a pure function so hot loops can keep the
// state in a register.
func wyNext(state uint64) (next, out uint64) {
	state += 0xa0761d6478bd642f
	hi, lo := bits.Mul64(state, state^0xe7037ed1a0b428db)
	return state, hi ^ lo
}
