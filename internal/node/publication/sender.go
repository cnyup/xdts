package publication

import (
	"context"
	"time"

	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/pkg/queue"
)

// MaxResults bounds the owner's publication completion queue and drain batch.
const MaxResults = 64

// DefaultPublishTimeout is the base allowance of a publisher that does not state
// its own budget: the time everything that does not depend on the size of the body
// may take. It matches the default of the P2P publishTimeout setting.
const DefaultPublishTimeout = 10 * time.Second

// Publisher sends a message and completes when the local peer receipts it.
type Publisher interface {
	Publish(context.Context, string, []byte) error
}

// Result is a local publication outcome; it does not acknowledge target SQL.
type Result struct {
	ID      string
	BatchID string
	Err     error
}

// Sender owns no outbox or transport lifecycle; its dependency accepts owned bytes.
type Sender struct{ publisher Publisher }

// Publish limits one transport operation to the publication budget of the body's
// size, or to the caller's deadline if that is earlier. The budget comes from the
// transport, so a body that the peers can still receive is not cut off here.
func (s *Sender) Publish(ctx context.Context, route string, body []byte) error {
	bounded, cancel := context.WithTimeout(ctx, PublishBudget(s.publisher, len(body)))
	defer cancel()
	return s.publisher.Publish(bounded, route, body)
}

// PublishJobs sends independent copies of persisted stage outputs in order.
func (s *Sender) PublishJobs(ctx context.Context, jobs []journal.Publication) error {
	for _, job := range jobs {
		if err := s.Publish(ctx, job.Route, append([]byte(nil), job.Body...)); err != nil {
			return err
		}
	}
	return nil
}

// Run receives immutable jobs and returns value outcomes until canceled or drained.
// Only the node owner decides whether a confirmed job can leave its durable outbox.
func (s *Sender) Run(ctx context.Context, jobs *queue.Queue[journal.Publication], results *queue.Queue[Result]) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-jobs.NotEmpty():
		}
		job, ok := jobs.Pop()
		if !ok {
			if jobs.IsClosed() {
				return
			}
			continue
		}
		err := s.Publish(ctx, job.Route, job.Body)
		result := Result{ID: job.ID, BatchID: job.BatchID, Err: err}
		if ctx.Err() != nil || results.PushWait(ctx, result) != nil {
			return
		}
	}
}

// PublishBudget returns how long one publication of size bytes may take through
// publisher. A publisher that states its own budget decides: its configured time
// allowance cannot be known here. Any other gets DefaultPublishTimeout as the base.
// Either way the time grows with the size of the body.
func PublishBudget(publisher any, size int) time.Duration {
	if budgeter, ok := publisher.(transport.Budgeter); ok {
		return budgeter.PublishBudget(size)
	}
	return transport.PublishBudget(DefaultPublishTimeout, size)
}

// NewSender binds bounded publications to the supplied transport dependency.
func NewSender(publisher Publisher) *Sender { return &Sender{publisher: publisher} }
