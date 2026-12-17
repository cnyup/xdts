package node

import (
	"context"
	"log/slog"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/stage"
	"xdts.io/mysql/internal/transport"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (n *runtimeOwner) handleStageRequest(_ context.Context, request requestMessage) bool {
	switch request.kind {
	case "stage-lookup":
		record, err := n.lookupStageJournal(request.stageKey)
		request.respond(responseMessage{stageRecord: record, err: err})
		return true
	case "stage-save":
		record := request.stageRecord
		var err error
		if request.metric.PipelineId != "" {
			if existing, lookupErr := n.lookupStageJournal(request.stageKey); lookupErr != nil || len(existing.Jobs) != 0 {
				request.respond(responseMessage{stageRecord: existing, err: lookupErr})
				return true
			}
			if saved, handled, commitErr := n.commitStageWithTelemetry(request); handled {
				request.respond(responseMessage{stageRecord: saved, err: commitErr})
				return true
			}
			record, err = n.appendStageTelemetry(request)
		}
		if err == nil {
			record, err = n.saveStageJournal(request.stageKey, record)
		}
		request.respond(responseMessage{stageRecord: record, err: err})
		return true
	default:
		return false
	}
}

// startPipelineQueue binds one processor per Transform worker and exactly
// one processor for every Load, including serial transform-to-load handoffs.
func (n *runtimeOwner) startPipelineQueue(ctx context.Context, pc *runtimev1alpha1.PipelineConfig) error {
	id := pc.Pipeline.Id
	key := "pipeline/" + id
	if _, exists := n.workers[key]; exists {
		return nil
	}
	queue := "pipeline." + id
	subCtx, cancel := context.WithCancel(ctx)
	var stages []*stage.Executor
	bind := func(requiredStage string) transport.Delivery {
		executor := n.stages.NewWorker()
		stages = append(stages, executor)
		return func(ctx context.Context, body []byte) error {
			return acceptedDurably(ctx, n.store, executor.Process(ctx, requiredStage, body))
		}
	}
	closeStages := func() {
		for _, executor := range stages {
			if err := executor.Close(); err != nil {
				slog.Warn("pipeline target pool close failed", slog.String("queue", queue))
			}
		}
	}
	serial := bind("")
	var err error
	if bus, ok := n.bus.(transport.PipelineSubscriber); ok && pc.Pipeline.Parameters.Parallelism > 1 {
		transforms := make([]transport.Delivery, pc.Pipeline.Parameters.Parallelism)
		for i := range transforms {
			transforms[i] = bind("transform")
		}
		err = bus.SubscribePipeline(subCtx, id, serial, transforms)
	} else {
		err = n.bus.Subscribe(subCtx, queue, []string{iproto.PipelineDataRoute(id)}, serial)
	}
	if err != nil {
		cancel()
		closeStages()
		return err
	}
	done := make(chan struct{})
	var subscriptionDone <-chan struct{}
	if bus, ok := n.bus.(transport.SubscriptionLifetimes); ok {
		subscriptionDone = bus.SubscriptionDone(queue)
	}
	n.workers[key] = worker{cancel: cancel, done: done}
	n.wg.Go(func() {
		defer close(done)
		<-subCtx.Done()
		if subscriptionDone != nil {
			<-subscriptionDone
		}
		closeStages()
	})
	return nil
}
