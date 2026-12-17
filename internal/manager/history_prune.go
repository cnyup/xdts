package manager

import (
	"context"
	"log/slog"
	"time"

	"xdts.io/mysql/internal/manager/repository/mysql"
)

const (
	// A backlog shortens the normal delay. Even then a pass rests at least as long as it ran.
	historyPruneInterval    = 10 * time.Minute
	historyPruneMinInterval = 10 * time.Second
	// historyPruneSlice is how many records one statement deletes, and historyPruneSlices how many
	// statements a run makes for one kind: a run deletes at most 50,000 records of a kind, and what is
	// left is for the next run.
	historyPruneSlice  = 1000
	historyPruneSlices = 50
	// historyPruneTimeout bounds one statement.
	historyPruneTimeout = 15 * time.Second
	// historyPrunePause is how long a run waits between two statements, which leaves the database to
	// the others.
	historyPrunePause = 200 * time.Millisecond
)

// historyPruner is implemented by storage that can drop the history that only records what happened.
type historyPruner interface {
	PruneHistory(ctx context.Context, kind string, before time.Time, limit int) (int64, error)
}

// runHistoryPruner prunes the history that the retention of the configuration bounds, once in
// historyPruneInterval, until ctx ends. It does nothing when no retention is set or the storage cannot
// prune. It runs off the owner, which does not wait for a delete.
func (m *Manager) runHistoryPruner(ctx context.Context) {
	retention := m.config.HistoryRetentionDuration()
	pruner, ok := m.store.(historyPruner)
	if retention <= 0 || !ok {
		return
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		start := time.Now()
		delay := historyPruneInterval
		if pruneHistory(ctx, pruner, start.UTC().Add(-retention), historyPrunePause) {
			delay = min(historyPruneInterval, max(historyPruneMinInterval, time.Since(start)))
		}
		timer.Reset(delay)
	}
}

// pruneHistory makes one run. For each kind it deletes slices of the records that are older than
// before, until a slice comes out short, the run has made its slices, or a statement fails: a failure
// of one kind does not stop the others.
func pruneHistory(ctx context.Context, pruner historyPruner, before time.Time, pause time.Duration) bool {
	backlog := false
	for _, kind := range prunedHistory() {
		start := time.Now()
		failed := false
		var total int64
		for range historyPruneSlices {
			if ctx.Err() != nil {
				return false
			}
			sliceCtx, cancel := context.WithTimeout(ctx, historyPruneTimeout)
			deleted, err := pruner.PruneHistory(sliceCtx, kind, before, historyPruneSlice)
			cancel()
			if err != nil {
				failed = true
				if ctx.Err() == nil {
					slog.Warn("manager history prune failed", slog.String("kind", kind), slog.Any("error", err))
				}
				break
			}
			total += deleted
			if deleted < historyPruneSlice || !pauseUnlessDone(ctx, pause) {
				break
			}
		}
		if ctx.Err() != nil {
			return false
		}
		const budget = historyPruneSlice * historyPruneSlices
		more := total >= budget
		fields := []slog.Attr{slog.String("kind", kind), slog.Int64("deleted", total), slog.Time("before", before)}
		if monitor, ok := pruner.(interface {
			HistoryLag(context.Context, string, time.Time, int) (mysql.HistoryLag, error)
		}); ok {
			probe, cancel := context.WithTimeout(ctx, historyPruneTimeout)
			lag, err := monitor.HistoryLag(probe, kind, before, budget)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("manager history backlog unavailable", slog.String("kind", kind))
				}
			} else {
				more = lag.Expired > 0
				fields = append(fields, slog.Int64("expired", lag.Expired), slog.Bool("expired_capped", lag.Capped))
				if !lag.Oldest.IsZero() {
					fields = append(fields, slog.Time("oldest", lag.Oldest))
				}
			}
		}
		backlog = backlog || more && !failed
		fields = append(fields, slog.Duration("elapsed", time.Since(start)))
		slog.LogAttrs(ctx, slog.LevelInfo, "manager history pruned", fields...)
	}
	return backlog
}

// pauseUnlessDone waits for d and reports whether ctx is still running when it is over.
func pauseUnlessDone(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// prunedHistory lists the kinds of history that a retention bounds. The commands and the audit records
// are not among them, see the repository.
func prunedHistory() []string {
	return []string{mysql.HistoryLogs, mysql.HistoryMetrics, mysql.HistoryAlarms}
}
