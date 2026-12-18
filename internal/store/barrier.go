package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"
)

// Barrierer is implemented by stores that commit without waiting for the disk.
//
// A commit of such a store is safe against the failure of the process, not against that of the
// machine: after a crash of the kernel or a loss of power the commits of the last moments can be
// gone, though the files are whole. Whoever makes a promise to another party on the strength of a
// commit, such as that a message was handled, asks for the barrier first.
type Barrierer interface {
	// Barrier returns when everything that was committed before the call is on stable storage.
	Barrier(ctx context.Context) error
}

// barrierTimeout bounds one sync of the log, which the callers of a barrier wait for.
const barrierTimeout = 30 * time.Second

// barrierRow forces a write so SQLite flushes the WAL at the synchronous commit.
type barrierRow struct {
	ID    int   `gorm:"column:id;primaryKey"`
	Count int64 `gorm:"column:count;not null"`
}

// TableName maps the row to runtime_barrier.
func (barrierRow) TableName() string { return "runtime_barrier" }

// barrierGate lets the callers that ask while a sync is under way share the next one: a sync that
// starts after a call has joined makes durable everything that was committed before the call, so one
// sync serves all of them. The disk is waited for once for many deliveries, not once for each.
type barrierGate struct {
	lock    sync.Mutex
	running bool
	waiting []chan error
	// syncs counts the syncs that were made.
	syncs atomic.Int64
}

// Barrier returns when everything that was committed to the database before the call is on stable
// storage. It returns early, with the error of the context, for a caller that stops waiting; the sync
// goes on for the others.
func (s *Runtime) Barrier(ctx context.Context) error {
	if s.shared != nil {
		// MySQL already flushes committed transactions. Verify that this
		// process still owns the schema before acknowledging them.
		return s.shared.Transaction(ctx, func(*gorm.DB) error { return nil })
	}
	done := make(chan error, 1)
	s.barrier.lock.Lock()
	s.barrier.waiting = append(s.barrier.waiting, done)
	start := !s.barrier.running
	s.barrier.running = true
	s.barrier.lock.Unlock()
	if start {
		go s.syncWaiting()
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// syncWaiting syncs for the callers that are waiting, and again for the ones that came while it did,
// until there are none.
func (s *Runtime) syncWaiting() {
	for {
		s.barrier.lock.Lock()
		batch := s.barrier.waiting
		s.barrier.waiting = nil
		if len(batch) == 0 {
			s.barrier.running = false
			s.barrier.lock.Unlock()
			return
		}
		s.barrier.lock.Unlock()
		err := s.syncLog()
		for _, done := range batch {
			done <- err
		}
	}
}

// syncLog makes one commit with the strongest setting, on the connection that all other commits use.
// The setting is returned to the configured one on the way out, so that the commits that follow are
// not made slower by it.
func (s *Runtime) syncLog() error {
	ctx, cancel := context.WithTimeout(context.Background(), barrierTimeout)
	defer cancel()
	sqlDB, err := s.orm.DB()
	if err != nil {
		return fmt.Errorf("sync runtime database: %w", err)
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("sync runtime database: %w", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "PRAGMA synchronous=FULL"); err != nil {
		return fmt.Errorf("sync runtime database: %w", err)
	}
	_, writeErr := conn.ExecContext(ctx, "INSERT INTO runtime_barrier (id, count) VALUES (1, 1) ON CONFLICT(id) DO UPDATE SET count = count + 1")
	_, restoreErr := conn.ExecContext(context.WithoutCancel(ctx), "PRAGMA "+configuredSynchronous())
	s.barrier.syncs.Add(1)
	if err := errors.Join(writeErr, restoreErr); err != nil {
		return fmt.Errorf("sync runtime database: %w", err)
	}
	return nil
}

// Barrier makes what was committed through the shared store durable, for a shared store that makes a
// difference between a commit and that.
func (s *Scope) Barrier(ctx context.Context) error {
	if barrier, ok := s.storage.(Barrierer); ok {
		return barrier.Barrier(ctx)
	}
	return nil
}

var (
	_ Barrierer = (*SQLite)(nil)
	_ Barrierer = (*Scope)(nil)
)

// configuredSynchronous is the setting of synchronous that every connection of the store is opened with.
func configuredSynchronous() string {
	for _, pragma := range sqlitePragmas {
		if strings.HasPrefix(pragma, "synchronous=") {
			return pragma
		}
	}
	return "synchronous=NORMAL"
}
