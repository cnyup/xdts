package database

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

func TestSQLBudgetConfig(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		limit     int
		invalid   bool
	}{
		{"unset", "", 0, false},
		{"disabled", "0", 0, false},
		{"minimum", "1", 1, false},
		{"maximum", "65535", 65535, false},
		{"overflow", "65536", 0, true},
		{"negative", "-1", 0, true},
		{"suffix", "10s", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := parseBudget(tc.raw)
			if (err != nil) != tc.invalid || (b == nil) != (tc.limit == 0) || b != nil && cap(b.slots) != tc.limit {
				t.Fatalf("budget=%v err=%v", b, err)
			}
		})
	}
}

func TestSQLBudgetSlotLifecycle(t *testing.T) {
	b, err := parseBudget("1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := b.dial(ctx, "tcp", "invalid-address"); err == nil || len(b.slots) != 0 {
		t.Fatal("failed dial retained capacity")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	addr := listener.Addr().String()
	conn, err := b.dial(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := b.dial(canceled, "tcp", addr); !errors.Is(err, context.Canceled) || len(b.slots) != 1 {
		t.Fatalf("waiting cancellation changed capacity: %v", err)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(b.slots) != 0 {
		t.Fatal("closed connection retained capacity")
	}
}
