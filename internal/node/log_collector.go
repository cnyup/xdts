package node

import (
	"context"
	"time"

	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/pkg/queue"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

type logCollector struct {
	records *queue.Queue[*telemetryv1alpha1.LogRecord]
	reports *reporter
	pending []journal.Publication
	batch   []*telemetryv1alpha1.LogRecord
	// loss counts the records that were dropped before the collector had them; the rest is what
	// the collector knows of the ones it could not encode and when it last said that records were
	// lost. All of it is the collector's own, apart from what loss holds.
	loss             *logLoss
	droppedNotedAt   time.Time
	unencoded        int
	unencodedErr     error
	unencodedNotedAt time.Time
}

func (l *logCollector) run(ctx context.Context) {
	timer := time.NewTicker(64 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			_ = l.flush(ctx)
		}
	}
}

func (l *logCollector) flush(ctx context.Context) error {
	l.noteLoss(time.Now())
	if len(l.pending) == 0 {
		if len(l.batch) == 0 {
			for len(l.batch) < maxLogBatch {
				record, ok := l.records.Pop()
				if !ok {
					break
				}
				// Retry diagnostics remain local to avoid recursive spooling.
				if !staysLocal(record.Message) {
					l.batch = append(l.batch, record)
				}
			}
		}
		if len(l.batch) == 0 {
			return nil
		}
		response := l.reports.encodeLogs(l.batch)
		l.pending = response.jobs
		l.batch = nil
		l.countSkipped(response)
		// A batch of nothing but records that could not be encoded has nothing to publish, and the
		// bus refuses an empty group.
		if len(l.pending) == 0 {
			return nil
		}
	}
	reports := make([]transport.Report, len(l.pending))
	for i, job := range l.pending {
		reports[i] = transport.Report{Route: job.Route, Body: job.Body}
	}
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := l.reports.accept(bounded, reports); err != nil {
		return err
	}
	l.pending = nil
	return nil
}

// drain runs after both the producers and the periodic flush have stopped.
func (l *logCollector) drain(ctx context.Context) error {
	for {
		if err := l.flush(ctx); err != nil {
			return err
		}
		if l.records.Len() == 0 && len(l.pending) == 0 && len(l.batch) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

func newLogCollector(records *queue.Queue[*telemetryv1alpha1.LogRecord], reports *reporter, loss *logLoss) *logCollector {
	return &logCollector{records: records, reports: reports, loss: loss}
}
