package node

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/publication"
	"xdts.io/mysql/internal/transport"
)

// unroutableGrace bounds how long a durable publication tolerates a missing
// destination queue. The target node declares its pipeline queue only after it
// applies the configuration, which can happen after the source node starts
// publishing; the heartbeat replays the outbox until the queue exists.
const unroutableGrace = time.Minute

func (n *runtimeOwner) startPublisher(ctx context.Context) {
	sender, jobs, results := n.sender, n.publishJobs, n.publishResults
	n.wg.Go(func() { sender.Run(ctx, jobs, results) })
}

func (n *runtimeOwner) applyPublicationResults(results []publication.Result) error {
	var removed []journal.Publication
	for _, result := range results {
		delete(n.publishing, result.ID)
		n.publishingBytes -= n.publishingSizes[result.ID]
		delete(n.publishingSizes, result.ID)
		job, exists := n.state.Outbox[result.ID]
		if !exists || result.BatchID != "" && job.BatchID != result.BatchID {
			delete(n.unroutableSince, result.ID)
			continue // A fenced job cannot affect the next generation's waiter.
		}
		if result.Err == nil {
			delete(n.unroutableSince, result.ID)
		}
		if result.Err != nil {
			if n.awaitingRoute(job, result.Err) {
				continue // The job stays in the outbox and the heartbeat replays it.
			}
			if result.BatchID != "" {
				if reply := n.waits[result.BatchID]; reply != nil {
					select {
					case reply <- responseMessage{err: result.Err}:
					default:
					}
					delete(n.waits, result.BatchID)
				}
			}
			continue
		}
		// A local peer receipt cannot acknowledge the remote database commit.
		if job.BatchID != "" && n.pendingBatch(job.BatchID) {
			n.publishedAt[job.ID] = time.Now()
			continue
		}
		removed = append(removed, job)
		delete(n.state.Outbox, result.ID)
		delete(n.publishedAt, result.ID)
	}
	if len(removed) == 0 {
		return nil
	}
	if err := n.save(); err != nil {
		if n.state.Outbox == nil {
			n.state.Outbox = make(map[string]journal.Publication, len(removed))
		}
		for _, job := range removed {
			n.state.Outbox[job.ID] = job
		}
		return err
	}
	n.finishObservationReports(removed)
	return nil
}

// awaitingRoute reports whether an unroutable publication is still inside its
// grace period. Only the first failure starts the clock, so a destination that
// never appears still surfaces the original error to the waiting worker.
func (n *runtimeOwner) awaitingRoute(job journal.Publication, err error) bool {
	if !errors.Is(err, transport.ErrUnroutable) {
		delete(n.unroutableSince, job.ID)
		return false
	}
	if n.unroutableSince == nil {
		n.unroutableSince = make(map[string]time.Time)
	}
	since, seen := n.unroutableSince[job.ID]
	if !seen {
		n.unroutableSince[job.ID] = time.Now()
		slog.Warn("publication destination queue is not declared yet", slog.String("route", job.Route), slog.String("batch_id", job.BatchID))
		return true
	}
	if time.Since(since) < unroutableGrace {
		return true
	}
	delete(n.unroutableSince, job.ID)
	return false
}
