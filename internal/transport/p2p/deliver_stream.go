package p2p

import (
	"context"
	"errors"
	"io"

	transportv1alpha1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// deliverStream reads the frames of one delivery. A single goroutine owns every Recv of the
// stream: it reads the ticket at once, and reads the body only once the handler has authorized
// the ticket, so that nothing of the body is held before then. The chunks are handed to the
// handler as an io.Reader, so the inbox writes the body to disk as it arrives and never holds it
// whole. The goroutine ends when the stream does, which is when the handler returns.
type deliverStream struct {
	ctx     context.Context
	first   chan string
	start   chan struct{}
	chunks  chan []byte
	errc    chan error
	done    chan struct{}
	started bool
	buf     []byte
}

func (d *deliverStream) fail(err error) {
	select {
	case d.errc <- err:
	default:
	}
}

func (d *deliverStream) feed(stream transportv1alpha1.Peer_DeliverServer) {
	defer close(d.chunks)
	frame, err := stream.Recv()
	if err != nil {
		d.fail(err)
		close(d.first)
		return
	}
	if frame.GetCredential() == "" {
		d.fail(errInvalid)
		close(d.first)
		return
	}
	d.first <- frame.GetCredential()
	select {
	case <-d.start:
	case <-d.done:
		return
	}
	for {
		frame, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			d.fail(err)
			return
		}
		chunk := frame.GetChunk()
		if chunk == nil {
			d.fail(errInvalid)
			return
		}
		select {
		case d.chunks <- chunk:
		case <-d.done:
			return
		}
	}
}

// credential waits for the ticket, as long as ctx allows.
func (d *deliverStream) credential(ctx context.Context) (string, error) {
	select {
	case credential, ok := <-d.first:
		if !ok {
			select {
			case err := <-d.errc:
				return "", err
			default:
				return "", errInvalid
			}
		}
		return credential, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// begin lets the body be read, bounded by ctx, which is the budget its size earns.
func (d *deliverStream) begin(ctx context.Context) {
	d.ctx = ctx
	if !d.started {
		d.started = true
		close(d.start)
	}
}

// Read is the body, in the order its chunks arrived. It ends at the end of the body, at the
// deadline of the delivery or at a stream that broke.
func (d *deliverStream) Read(p []byte) (int, error) {
	for len(d.buf) == 0 {
		select {
		case <-d.ctx.Done():
			return 0, d.ctx.Err()
		case chunk, ok := <-d.chunks:
			if !ok {
				select {
				case err := <-d.errc:
					return 0, err
				default:
					return 0, io.EOF
				}
			}
			d.buf = chunk
		}
	}
	n := copy(p, d.buf)
	d.buf = d.buf[n:]
	return n, nil
}

// stop releases the goroutine that reads the stream. It is called once the handler is done with
// the delivery, whether it ended at the body, at the deadline or at a stream that broke.
func (d *deliverStream) stop() { close(d.done) }

func newDeliverStream(stream transportv1alpha1.Peer_DeliverServer) *deliverStream {
	d := &deliverStream{first: make(chan string, 1), start: make(chan struct{}), chunks: make(chan []byte, 4), errc: make(chan error, 1), done: make(chan struct{})}
	go d.feed(stream)
	return d
}
