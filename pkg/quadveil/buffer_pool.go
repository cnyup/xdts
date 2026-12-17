package quadveil

import "sync"

// byteBufferPool owns shared bounded buffers used by readers and writers.
type byteBufferPool struct {
	pool sync.Pool
}

var bufferPool byteBufferPool

func (p *byteBufferPool) get() []byte {
	if cached := p.pool.Get(); cached != nil {
		return *cached.(*[]byte)
	}
	return make([]byte, readBufferSize)
}

func (p *byteBufferPool) put(b []byte) {
	if cap(b) == readBufferSize {
		b = b[:readBufferSize]
		p.pool.Put(&b)
	}
}
