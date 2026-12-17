package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// databaseProbeInterval is how often the background probe checks the database.
	databaseProbeInterval = time.Second
	// databaseProbeTimeout bounds one probe.
	databaseProbeTimeout = 2 * time.Second
	// databaseFailureLimit is how many probes in a row must fail before the
	// database is reported unavailable.
	databaseFailureLimit = 3
)

var errDatabaseUnavailable = errors.New("manager database is unavailable")

// databaseMonitor probes the database in the background and keeps the verdict
// where request paths can read it without touching the database. One failed
// probe proves little: a network stall or a busy server is enough. The database
// is therefore reported unavailable only after failureLimit probes in a row
// have failed, and available again by the first probe that succeeds. The
// probing goroutine is the only writer of the verdict.
type databaseMonitor struct {
	probe        func(context.Context) error
	interval     time.Duration
	timeout      time.Duration
	failureLimit int32

	failures  atomic.Int32 // consecutive failed probes, never above failureLimit
	closed    atomic.Bool
	startOnce sync.Once
	cancel    context.CancelFunc
	done      chan struct{}
}

// ensureStarted starts probing the first time somebody asks for the verdict. A
// store that nobody asks about never probes.
func (m *databaseMonitor) ensureStarted() { m.startOnce.Do(m.start) }

// start begins probing every interval until close is called.
func (m *databaseMonitor) start() {
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	m.done = make(chan struct{})
	go func() {
		defer close(m.done)
		ticker := time.NewTicker(m.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.step(ctx)
			}
		}
	}()
}

// step runs one probe and records its outcome. Only the probing goroutine
// calls it.
func (m *databaseMonitor) step(ctx context.Context) {
	probeCtx, cancel := context.WithTimeout(ctx, m.timeout)
	err := m.probe(probeCtx)
	cancel()
	if ctx.Err() != nil {
		// Stopped while probing: the outcome says nothing about the database.
		return
	}
	if err == nil {
		if m.failures.Swap(0) >= m.failureLimit {
			slog.Info("manager database available again")
		}
		return
	}
	if m.failures.Load() >= m.failureLimit {
		// Already reported; the count stays at the limit until a probe succeeds.
		return
	}
	failures := m.failures.Add(1)
	slog.Debug("manager database probe failed", slog.Int("failed_probes", int(failures)), slog.String("error_type", fmt.Sprintf("%T", err)))
	if failures == m.failureLimit {
		slog.Warn("manager database unavailable", slog.Int("failed_probes", int(failures)))
	}
}

// check returns the current verdict. It never touches the database.
func (m *databaseMonitor) check() error {
	if m.closed.Load() || m.failures.Load() >= m.failureLimit {
		return errDatabaseUnavailable
	}
	return nil
}

// close stops probing and waits for the probing goroutine to end. A closed
// monitor reports the database unavailable.
func (m *databaseMonitor) close() {
	m.closed.Store(true)
	// Wait for a start that is under way, and keep a later one from happening.
	m.startOnce.Do(func() {})
	if m.cancel != nil {
		m.cancel()
		<-m.done
	}
}

func newDatabaseMonitor(probe func(context.Context) error, interval, timeout time.Duration, failureLimit int) *databaseMonitor {
	return &databaseMonitor{probe: probe, interval: interval, timeout: timeout, failureLimit: int32(failureLimit)}
}
