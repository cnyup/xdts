package p2p

import "context"

// frameResult is one frame read from a stream, or the error that ended it.
type frameResult[T any] struct {
	frame T
	err   error
}

// frameReader reads one frame per request on a dedicated goroutine. After cancellation the
// read may still be in progress, so the owner must discard the reader.
type frameReader[T any] struct {
	want   chan struct{}
	frames chan frameResult[T]
	done   chan struct{}
}

// next reads the next frame, as long as ctx allows.
func (r *frameReader[T]) next(ctx context.Context) (T, error) {
	var zero T
	select {
	case r.want <- struct{}{}:
	case <-ctx.Done():
		return zero, ctx.Err()
	}
	select {
	case result := <-r.frames:
		return result.frame, result.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

// stop releases the goroutine that reads the stream.
func (r *frameReader[T]) stop() { close(r.done) }

func newFrameReader[T any](recv func() (T, error)) *frameReader[T] {
	r := &frameReader[T]{want: make(chan struct{}), frames: make(chan frameResult[T], 1), done: make(chan struct{})}
	go func() {
		for {
			select {
			case <-r.want:
			case <-r.done:
				return
			}
			frame, err := recv()
			select {
			case r.frames <- frameResult[T]{frame: frame, err: err}:
			case <-r.done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return r
}
