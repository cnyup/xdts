package queue

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestFIFOAcrossResizeAndWrap(t *testing.T) {
	q := New[int](100)
	initial := q.Alloc()
	pop := func(want int) {
		t.Helper()
		select {
		case <-q.NotEmpty():
		case <-time.After(time.Second):
			t.Fatalf("missed signal for %d", want)
		}
		if got, ok := q.Pop(); !ok || got != want {
			t.Fatalf("got %d, %v, want %d", got, ok, want)
		}
	}
	for i := range 110 {
		if err := q.Push(i); err != nil {
			t.Fatal(err)
		}
		if i < 10 {
			pop(i)
		}
	}
	if q.Alloc() <= initial || q.Alloc() > q.Cap() || !errors.Is(q.Push(110), ErrFull) {
		t.Fatal("incorrect growth or capacity limit")
	}
	for i := 10; i < 110; i++ {
		pop(i)
	}
	if q.Len() != 0 || q.Alloc() >= q.Cap() || q.Alloc() < initial {
		t.Fatalf("unexpected size after drain: len=%d alloc=%d", q.Len(), q.Alloc())
	}
}

func TestFullQueueCancelAndClose(t *testing.T) {
	q := New[int](1)
	if err := q.Push(1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := q.PushWait(ctx, 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled push returned %v", err)
	}
	result := make(chan error, 1)
	go func() { result <- q.PushWait(t.Context(), 3) }()
	q.Close()
	q.Close()
	select {
	case err := <-result:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("push during close returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("close did not release producer")
	}
	if got, ok := q.Pop(); !ok || got != 1 {
		t.Fatal("close dropped the queued item")
	}
}
