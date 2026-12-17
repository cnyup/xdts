package node

import (
	"context"
	"fmt"

	"xdts.io/mysql/internal/store"
)

// acceptedDurably waits for the runtime store's durability barrier before the inbox can forget
// a message. A handler or barrier error keeps the delivery eligible for retry.
func acceptedDurably(ctx context.Context, storage store.Interface, handled error) error {
	if handled != nil {
		return handled
	}
	barrier, ok := storage.(store.Barrierer)
	if !ok {
		return nil
	}
	if err := barrier.Barrier(ctx); err != nil {
		return fmt.Errorf("runtime state is not durable yet: %w", err)
	}
	return nil
}
