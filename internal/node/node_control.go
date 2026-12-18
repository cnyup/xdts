package node

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/transport"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// nodeControl runs exclusively in its runtimeOwner event loop. It owns the
// node-wide desired configuration; pipeline modules own all execution state.
type nodeControl struct {
	owner          *runtimeOwner
	supervisor     *supervisor
	reports        *reporter
	applying       bool
	nextApply      bool
	lastFailure    time.Time
	reportRevision uint64
	reportID       string
	reported       map[string]pipelineConfigurationProgress
}

func (c *nodeControl) start(ctx context.Context) error {
	c.owner.hello(ctx)
	c.owner.resumeTopology(ctx)
	c.apply(ctx)
	return nil
}
func (c *nodeControl) tick(ctx context.Context) {
	n := c.owner
	n.expireDeferredControls(time.Now())
	n.resumeTopology(ctx)
	for key, task := range n.workers {
		select {
		case <-task.done:
			delete(n.workers, key)
		default:
		}
	}
	for _, job := range n.state.Outbox {
		n.enqueue(job)
	}
	n.reportHeartbeat()
	c.apply(ctx)
}
func (c *nodeControl) configure(ctx context.Context, envelope *runtimev1alpha1.Envelope, cfg *runtimev1alpha1.RuntimeConfig) error {
	n := c.owner
	if cfg.Revision < n.state.Config.Revision {
		return nil
	}
	sameRevision := cfg.Revision == n.state.Config.Revision
	previousID := n.state.PendingConfigID
	// The desired version and its correlation must share the first durable commit.
	n.state.PendingConfigID = envelope.Id
	if err := n.installConfiguration(cfg); err != nil {
		n.state.PendingConfigID = previousID
		return err
	}
	if sameRevision && previousID != envelope.Id {
		// An unchanged version can arrive with a new manager correlation ID.
		if err := n.save(); err != nil {
			return err
		}
	}
	c.nextApply = true
	c.apply(ctx)
	return nil
}
func (c *nodeControl) apply(ctx context.Context) {
	if c.applying || ctx.Err() != nil {
		return
	}
	n := c.owner
	var cfg *runtimev1alpha1.RuntimeConfig
	if c.nextApply {
		c.nextApply = false
		cfg = n.state.Config.DeepCopy()
		for revision, history := range n.state.History {
			if revision >= cfg.Revision {
				continue
			}
			for _, pc := range history.Pipelines {
				cfg.History = append(cfg.History, &runtimev1alpha1.PipelineConfigRevision{Revision: revision, Config: pc.DeepCopy()})
			}
		}
		slices.SortFunc(cfg.History, func(a, b *runtimev1alpha1.PipelineConfigRevision) int {
			return cmp.Compare(a.Revision, b.Revision)
		})
	}
	deferred := make(map[string][]byte, len(n.state.DeferredControls))
	if n.deferredControlsReady() {
		for id, body := range n.state.DeferredControls {
			deferred[id] = slices.Clone(body)
		}
	}
	c.applying = true
	n.wg.Go(func() {
		if cfg != nil {
			c.reports.configure(cfg)
		}
		progress, err := c.supervisor.apply(ctx, cfg)
		var handled []string
		if err == nil {
			handled = c.routeDeferred(ctx, progress, deferred)
		}
		n.submit(ctx, requestMessage{kind: "pipeline-configuration-progress", configuration: progress, failure: err, deferredIDs: handled})
	})
}

// Already admitted controls can run while another pipeline is draining. Each
// target owner receives its own controls in envelope order.
func (c *nodeControl) routeDeferred(ctx context.Context, progress configurationProgress, deferred map[string][]byte) []string {
	type controlDelivery struct {
		id       string
		envelope *runtimev1alpha1.Envelope
	}
	deliveries := make(map[string][]controlDelivery)
	var handled []string
	for id, body := range deferred {
		envelope, err := runtimev1alpha1.DecodeEnvelope(body)
		if err != nil {
			handled = append(handled, id)
			continue
		}
		if envelope.Revision > progress.revision {
			continue
		}
		if _, exists := progress.pipelines[envelope.PipelineId]; !exists {
			handled = append(handled, id)
			continue
		}
		deliveries[envelope.PipelineId] = append(deliveries[envelope.PipelineId], controlDelivery{id: id, envelope: envelope})
	}
	// The initial route acceptance is a small local operation, but different
	// pipelines may wait on distinct stores or handlers. Give each its own budget.
	var group sync.WaitGroup
	var mu sync.Mutex
	for _, deliveries := range deliveries {
		slices.SortFunc(deliveries, func(a, b controlDelivery) int {
			if match := a.envelope.At.AsTime().Compare(b.envelope.At.AsTime()); match != 0 {
				return match
			}
			return cmp.Compare(a.id, b.id)
		})
		group.Go(func() {
			routeCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			var accepted []string
			for _, delivery := range deliveries {
				err := c.supervisor.route(routeCtx, delivery.envelope)
				if err != nil && !transport.IsPermanent(err) {
					break
				}
				accepted = append(accepted, delivery.id)
			}
			mu.Lock()
			handled = append(handled, accepted...)
			mu.Unlock()
		})
	}
	group.Wait()
	return handled
}

// Limit a progress report to the remaining outbox slots and a small SQLite
// transaction. The next round resumes with the observations still unpublished.
const maxConfigurationReports = 128

func (c *nodeControl) reportConfigurationProgress(progress configurationProgress) error {
	n := c.owner
	n.pipelineWorkers = int64(progress.workerCount)
	if progress.revision != n.state.Config.Revision || progress.revision == 0 {
		return nil
	}
	id := n.state.PendingConfigID
	if c.reportRevision != progress.revision || id != "" && c.reportID != id {
		c.reportRevision = progress.revision
		c.reportID = id
		if c.reportID == "" {
			c.reportID = metav1.NewID()
		}
		c.reported = make(map[string]pipelineConfigurationProgress, len(progress.pipelines))
	}
	room := min(maxConfigurationReports, outboxLimit("report")-n.outboxCount("report"))
	if room <= 0 {
		return nil
	}
	var jobs []journal.Publication
	emitted := make(map[string]pipelineConfigurationProgress)
	allStaged := true
	for pipeline, status := range progress.pipelines {
		status.workers = 0 // Only the phase, message and blocking batch go on the wire.
		if c.reported[pipeline] == status {
			continue
		}
		if len(jobs) == room {
			allStaged = false
			break
		}
		job, err := n.reportPublication(runtimev1alpha1.KindConfigAck, pipeline, &runtimev1alpha1.Ack{Id: c.reportID, Revision: progress.revision, PipelineConfiguration: &runtimev1alpha1.PipelineConfigurationObservation{
			Phase: status.phase, Message: status.message, BlockingBatchId: status.batch,
		}})
		if err != nil {
			return err
		}
		jobs = append(jobs, job)
		emitted[pipeline] = status
	}
	if progress.complete && allStaged && len(jobs) < room && !n.deferredControlsReady() && id != "" {
		job, err := n.reportPublication(runtimev1alpha1.KindConfigAck, "", &runtimev1alpha1.Ack{Id: id, Revision: progress.revision, Success: true})
		if err != nil {
			return err
		}
		jobs = append(jobs, job)
		n.state.PendingConfigID = ""
	}
	if err := n.persistReports(jobs); err != nil {
		n.state.PendingConfigID = id
		return err
	}
	for pipeline, status := range emitted {
		c.reported[pipeline] = status
	}
	return nil
}

func (c *nodeControl) handleRequest(ctx context.Context, request requestMessage) bool {
	n := c.owner
	switch request.kind {
	case "pipeline-configuration-progress":
		c.applying = false
		if request.failure != nil {
			c.nextApply = true
			request.respond(responseMessage{err: request.failure})
			return true
		}
		if request.configuration.revision == n.state.Config.Revision {
			for _, id := range request.deferredIDs {
				delete(n.state.DeferredControls, id)
			}
			if len(request.deferredIDs) > 0 {
				if err := n.save(); err != nil {
					request.respond(responseMessage{err: err})
					return true
				}
			}
			if err := c.reportConfigurationProgress(request.configuration); err != nil && (c.lastFailure.IsZero() || time.Since(c.lastFailure) > time.Minute) {
				slog.Warn("pipeline configuration progress report deferred", slog.Any("error", err))
				c.lastFailure = time.Now()
			}
		}
		request.respond(responseMessage{})
		if c.nextApply {
			c.apply(ctx)
		}
		return true
	case "defer-control":
		envelope := request.envelope
		control := new(runtimev1alpha1.PipelineControl)
		err := envelope.DecodePayload(control)
		if err == nil && (!metav1.ValidID(control.Id) || control.PipelineId != envelope.PipelineId || !metav1.ValidID(control.PipelineId)) {
			err = errors.New("invalid deferred pipeline control")
		}
		if err != nil {
			// What is wrong here is in the control itself, so it is wrong on every
			// delivery: the control is rejected rather than retried.
			request.respond(responseMessage{err: transport.Permanent(err)})
			return true
		}
		if envelope.Revision <= n.state.Config.Revision && !slices.ContainsFunc(n.state.Config.Pipelines, func(pc *runtimev1alpha1.PipelineConfig) bool { return pc.Pipeline.Id == envelope.PipelineId }) {
			request.respond(responseMessage{})
			return true
		}
		request.respond(responseMessage{err: n.deferControl(envelope, time.Now())})
		return true
	default:
		return false
	}
}

func newNodeControl(owner *runtimeOwner, supervisor *supervisor, reports *reporter) *nodeControl {
	c := &nodeControl{owner: owner, supervisor: supervisor, reports: reports, nextApply: true}
	owner.onStart = c.start
	owner.onTick = c.tick
	owner.onRequest = c.handleRequest
	owner.configHandler = c.configure
	return c
}
