package node

import (
	"context"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"xdts.io/mysql/internal/node/publication"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/pkg/queue"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Name returns the registered module name.
func (n *runtimeOwner) Name() string {
	if n.pipelineID == "" {
		return "node-control"
	}
	return pipelineModuleName(n.pipelineID)
}

// start publishes the cancellation handle before making this owner routable.
// Cancelling it also interrupts a Subscribe blocked during startup.
func (n *runtimeOwner) start(parent context.Context) {
	n.executionContext, n.requestStop = context.WithCancel(parent)
	go n.run(n.executionContext)
}

// ownerDone covers both the loop and every worker using the owner's store.
// A timed-out removal leaves the old owner in the supervisor until this closes.
func (n *runtimeOwner) stop(ctx context.Context) error {
	n.requestStop()
	select {
	case <-n.ownerDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *runtimeOwner) run(ctx context.Context) {
	defer close(n.ownerDone)
	defer func() {
		n.requestStop()
		n.requests.Close()
		for _, task := range n.workers {
			task.cancel()
		}
		n.wg.Wait()
	}()
	defer func() {
		if value := recover(); value != nil {
			slog.Error("runtime owner handler panicked", slog.String("module", n.Name()), slog.Any("panic", value), slog.String("stack", string(debug.Stack())))
		}
	}()
	n.executionFailure = n.startExecution()
	close(n.startupDone)
	tick := time.NewTicker(n.config.HeartbeatIntervalDuration())
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if n.onTick != nil {
				n.onTick(ctx)
			} else {
				n.pipelineTick(ctx)
			}
		case <-n.publishResults.NotEmpty():
			n.drainPublicationResults()
		case <-n.requests.NotEmpty():
			request, ok := n.requests.Pop()
			if !ok {
				continue
			}
			switch request.kind {
			case "module-state":
				request.respond(responseMessage{configuration: n.configurationProgress(), err: n.executionFailure})
			case "pipeline-configuration":
				request.respond(responseMessage{err: n.handlePipelineConfiguration(ctx, request.envelope)})
			default:
				n.handleRequest(ctx, request)
			}
		}
	}
}

func (n *runtimeOwner) configurationProgress() pipelineConfigurationProgress {
	progress := pipelineConfigurationProgress{revision: n.state.Config.Revision, phase: pipelineApplied, workers: len(n.workers)}
	if n.transition == nil {
		return progress
	}
	progress.phase = pipelineApplying
	if len(n.state.Config.Pipelines) == 0 || strings.EqualFold(n.state.Config.Pipelines[0].Channel.Status, "START") {
		return progress
	}
	if pending := n.state.Pending[n.pipelineID]; pending != nil {
		progress.batch = pending.Id
	}
	if window := n.state.Windows[n.pipelineID]; len(window) > 0 {
		progress.batch = window[0].Batch.Id
	}
	if progress.batch != "" {
		progress.phase = pipelineDraining
		if progress.batch == n.state.LoadFailureBatch {
			progress.phase = pipelineBlocked
			progress.message = "Target could not load the retained batch"
		}
	}
	return progress
}

func (n *runtimeOwner) startExecution() error {
	n.startPublisher(n.executionContext)
	var err error
	if n.onStart != nil {
		err = n.onStart(n.executionContext)
	} else {
		err = n.startWorkers(n.executionContext)
	}
	if err == nil && n.transition != nil {
		n.transitionReady = true
		n.finishConfigTransition(n.executionContext)
	}
	for _, job := range n.state.Outbox {
		n.enqueue(job)
	}
	for _, cmd := range n.state.Commands {
		if cmd.Status != "running" {
			n.report(n.executionContext, runtimev1alpha1.KindCommandAck, cmd.PipelineId, cmd)
		}
	}
	return err
}

func (n *runtimeOwner) dispatch(ctx context.Context, request requestMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if n.executionContext.Err() != nil {
		return transport.ErrClosed
	}
	for {
		switch err := n.requests.Push(request); err {
		case queue.ErrClosed:
			return transport.ErrClosed
		case queue.ErrFull:
		default:
			return err
		}
		select {
		case <-n.executionContext.Done():
			return transport.ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		case <-n.requests.NotFull():
		}
	}
}

func (n *runtimeOwner) submit(ctx context.Context, request requestMessage) responseMessage {
	bounded, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if request.reply == nil {
		request.reply = make(chan responseMessage, 1)
	}
	request = request.owned()
	if err := n.dispatch(bounded, request); err != nil {
		return responseMessage{err: err}
	}
	select {
	case result := <-request.reply:
		return result
	case <-n.executionContext.Done():
		return responseMessage{err: transport.ErrClosed}
	case <-bounded.Done():
		return responseMessage{err: bounded.Err()}
	}
}

func (n *runtimeOwner) drainPublicationResults() {
	var results []publication.Result
	for len(results) < publication.MaxResults {
		result, ok := n.publishResults.Pop()
		if !ok {
			break
		}
		results = append(results, result)
	}
	if err := n.applyPublicationResults(results); err != nil {
		slog.Warn("publication results could not be saved", slog.String("module", n.Name()), slog.Any("error", err))
	}
}

func (n *runtimeOwner) pipelineTick(ctx context.Context) {
	n.expireDeferredControls(time.Now())
	n.collectFullSyncStages(ctx)
	if n.executionFailure != nil {
		if len(n.retiring) > 0 {
			return // The current transition will retry after the old workers join.
		}
		n.executionFailure = n.startWorkers(ctx)
		if n.executionFailure != nil {
			return
		}
		if n.transition != nil {
			n.transitionReady = true
			n.finishConfigTransition(ctx)
		}
	}
	for key, task := range n.workers {
		if strings.HasPrefix(key, "command/") || strings.HasPrefix(key, verifyWorkerPrefix) {
			select {
			case <-task.done:
				delete(n.workers, key)
			default:
			}
		}
	}
	for _, job := range n.state.Outbox {
		n.enqueue(job)
	}
	if err := n.reportObservations(); err != nil {
		n.noteReportFailure("observation", n.pipelineID, err)
	}
	for _, pc := range n.state.Config.Pipelines {
		if n.transition != nil && !n.transitionReady {
			break
		}
		id := pc.Pipeline.Id
		if worker, exists := n.workers["source/"+id]; exists {
			select {
			case <-worker.done:
				delete(n.workers, "source/"+id)
				var exit sourceExit
				if worker.exit != nil {
					exit = *worker.exit
				}
				if failures, wait := n.sourceRestarts.exited(id, exit.failed, exit.ran, sourceRestartCap, n.restartCap()); wait > 0 {
					slog.Warn("source worker restart delayed",
						slog.String("pipeline_id", id), slog.Int("failures", failures), slog.Int("wait_ticks", wait))
				}
			default:
				continue
			}
		}
		if n.isSource(pc) && n.sourceRestarts.due(id) {
			n.startSource(ctx, pc)
		}
	}
}

func pipelineModuleName(id string) string { return "pipeline/" + id }
