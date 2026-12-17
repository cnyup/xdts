package node

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/publication"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

type reportResponse struct {
	jobs []journal.Publication
	// skipped is how many of the log records of an encode-logs request could not be encoded, and
	// skipErr is the reason of the last of them.
	skipped int
	skipErr error
}

type reporter struct {
	spool     transport.ReportSpool
	config    *corev1alpha1.NodeBootstrap
	write     chan struct{}
	mu        sync.RWMutex
	revision  uint64
	pipelines map[string]bool
}

func (r *reporter) configure(cfg *runtimev1alpha1.RuntimeConfig) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.revision = max(r.revision, cfg.Revision)
	for _, pc := range cfg.GetPipelines() {
		r.pipelines[pc.Pipeline.Id] = true
	}
	for _, history := range cfg.GetHistory() {
		r.pipelines[history.Config.Pipeline.Id] = true
	}
}

func (r *reporter) encodeLogs(logs []*telemetryv1alpha1.LogRecord) *reportResponse {
	r.mu.RLock()
	defer r.mu.RUnlock()
	response := &reportResponse{}
	for _, record := range logs {
		job, err := r.encodeLog(record)
		if err != nil {
			// One malformed diagnostic must not block the entire log stream.
			response.skipped++
			response.skipErr = err
			continue
		}
		response.jobs = append(response.jobs, job)
	}
	return response
}

// encodeLog makes the signed report of one log record, which is a copy of it that carries this node.
func (r *reporter) encodeLog(record *telemetryv1alpha1.LogRecord) (journal.Publication, error) {
	record = record.DeepCopy()
	record.NodeId = r.config.GetId()
	if record.PipelineId != "" && !r.pipelines[record.PipelineId] {
		if record.Fields == nil {
			record.Fields = make(map[string]string)
		}
		record.Fields["reported_pipeline_id"] = record.PipelineId
		record.PipelineId = ""
	}
	switch record.Level {
	case "DEBUG", "INFO", "WARN", "ERROR":
	default:
		record.Level = "INFO"
	}
	envelope, err := runtimev1alpha1.NewEnvelope(runtimev1alpha1.KindLog, r.config.GetId(), record.PipelineId, r.revision, record)
	if err != nil {
		return journal.Publication{}, err
	}
	envelope.Id = record.Id
	envelope.At = record.At
	body, err := envelope.Encode(r.config.GetMessageKey())
	if err != nil {
		return journal.Publication{}, err
	}
	return journal.Publication{ID: envelope.Id, Route: iproto.ManagerRoute(envelope.Kind, r.config.GetId()), Body: body}, nil
}

// A single replay loop advances the durable prefix independently of local writes.
func (r *reporter) run(ctx context.Context) {
	var lastFailure time.Time
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		busy, err := r.spool.ReplayReports(ctx)
		delay := 200 * time.Millisecond
		if err != nil {
			delay = time.Second
			if ctx.Err() == nil && time.Since(lastFailure) > time.Minute {
				slog.Warn("node report replay deferred", slog.String("node_id", r.config.GetId()))
				lastFailure = time.Now()
			}
		} else if busy {
			delay = 0
		}
		timer.Reset(delay)
	}
}

func (r *reporter) accept(ctx context.Context, reports []transport.Report) error {
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	select {
	case <-bounded.Done():
		return bounded.Err()
	case r.write <- struct{}{}:
		defer func() { <-r.write }()
	}
	return r.spool.PublishReports(bounded, reports)
}

type reportingPublisher struct {
	bus     transport.Bus
	reports *reporter
}

// Publish sends Manager reports to the local spool and other messages to the bus.
func (p reportingPublisher) Publish(ctx context.Context, route string, body []byte) error {
	if strings.HasPrefix(route, "manager.") {
		return p.reports.accept(ctx, []transport.Report{{Route: route, Body: body}})
	}
	return p.bus.Publish(ctx, route, body)
}

// PublishBudget is the budget of the bus; a report only waits for the local spool.
func (p reportingPublisher) PublishBudget(size int) time.Duration {
	return publication.PublishBudget(p.bus, size)
}
func (n *runtimeOwner) bindReporter(reports *reporter) {
	*n.sender = *publication.NewSender(reportingPublisher{bus: n.bus, reports: reports})
}

func newReporter(cfg *corev1alpha1.NodeBootstrap, spool transport.ReportSpool, revision uint64) *reporter {
	return &reporter{spool: spool, write: make(chan struct{}, 1), config: cfg.DeepCopy(), revision: revision, pipelines: make(map[string]bool)}
}
