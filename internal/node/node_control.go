package node

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"xdts.io/mysql/internal/transport"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// nodeControl runs exclusively in its runtimeOwner event loop. It owns the
// node-wide desired configuration; pipeline modules own all execution state.
type nodeControl struct {
	owner           *runtimeOwner
	supervisor      *supervisor
	reports         *reporter
	applying        bool
	appliedRevision uint64
	needsApply      bool
	lastFailure     time.Time
	statsInFlight   bool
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
	if !c.statsInFlight {
		c.statsInFlight = true
		n.wg.Go(func() {
			bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			response := requestMessage{kind: "supervisor-statistics", workerCount: c.supervisor.workerCount(bounded)}
			n.submit(ctx, response)
		})
	}
	n.reportHeartbeat()
	if c.needsApply || n.deferredControlsReady() {
		c.apply(ctx)
	}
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
	if sameRevision {
		// An unchanged version can arrive with a new manager correlation ID.
		if err := n.save(); err != nil {
			return err
		}
	}
	c.needsApply = true
	c.apply(ctx)
	return nil
}
func (c *nodeControl) apply(ctx context.Context) {
	if c.applying || ctx.Err() != nil {
		return
	}
	n := c.owner
	cfg := n.state.Config.DeepCopy()
	for revision, history := range n.state.History {
		if revision >= cfg.Revision {
			continue
		}
		for _, pc := range history.Pipelines {
			cfg.History = append(cfg.History, &runtimev1alpha1.PipelineConfigRevision{Revision: revision, Config: pc.DeepCopy()})
		}
	}
	// Stable ordering makes history validation deterministic.
	slices.SortFunc(cfg.History, func(a, b *runtimev1alpha1.PipelineConfigRevision) int {
		if a.Revision < b.Revision {
			return -1
		}
		if a.Revision > b.Revision {
			return 1
		}
		return 0
	})
	deferred := make(map[string][]byte, len(n.state.DeferredControls))
	for id, body := range n.state.DeferredControls {
		deferred[id] = slices.Clone(body)
	}
	c.applying = true
	n.wg.Go(func() {
		bounded, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		c.reports.configure(cfg)
		err := c.supervisor.apply(bounded, cfg)
		var handled []string
		if err == nil {
			for id, body := range deferred {
				envelope, decodeErr := runtimev1alpha1.DecodeEnvelope(body)
				if decodeErr != nil {
					err = decodeErr
					break
				}
				if envelope.Revision > cfg.Revision {
					continue
				}
				known := slices.ContainsFunc(cfg.Pipelines, func(pc *runtimev1alpha1.PipelineConfig) bool { return pc.Pipeline.Id == envelope.PipelineId })
				if known {
					if routeErr := c.supervisor.route(bounded, envelope); routeErr != nil {
						err = routeErr
						break
					}
				}
				handled = append(handled, id)
			}
		}
		n.submit(ctx, requestMessage{kind: "pipelines-applied", revision: cfg.Revision, failure: err, deferredIDs: handled})
	})
}
func (c *nodeControl) handleRequest(ctx context.Context, request requestMessage) bool {
	n := c.owner
	switch request.kind {
	case "supervisor-statistics":
		c.statsInFlight = false
		n.pipelineWorkers = int64(request.workerCount)
		request.respond(responseMessage{})
		return true
	case "pipelines-applied":
		c.applying = false
		for _, id := range request.deferredIDs {
			delete(n.state.DeferredControls, id)
		}
		if request.failure != nil {
			c.needsApply = true
			if c.lastFailure.IsZero() || time.Since(c.lastFailure) > time.Minute {
				slog.Warn("pipeline modules reconciliation deferred", slog.Any("error", request.failure))
				c.lastFailure = time.Now()
			}
			request.respond(responseMessage{err: n.save()})
			return true
		}
		c.appliedRevision = request.revision
		c.needsApply = n.state.Config.Revision != request.revision
		if !c.needsApply && n.state.PendingConfigID != "" {
			id := n.state.PendingConfigID
			envelope, err := n.reportEnvelope(runtimev1alpha1.KindConfigAck, "", &runtimev1alpha1.Ack{Id: id, Revision: request.revision, Success: true})
			if err == nil {
				err = n.persistReport(envelope)
			}
			if err != nil {
				c.needsApply = true
				request.respond(responseMessage{err: err})
				return true
			}
			n.state.PendingConfigID = ""
		}
		request.respond(responseMessage{err: n.save()})
		if c.needsApply {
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
	c := &nodeControl{owner: owner, supervisor: supervisor, reports: reports, needsApply: true}
	owner.onStart = c.start
	owner.onTick = c.tick
	owner.onRequest = c.handleRequest
	owner.configHandler = c.configure
	return c
}
