package node

import (
	"context"
	"errors"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/stage"
	workermodel "xdts.io/mysql/internal/node/worker"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// stageReceiptJobDone prepares a signed completion proof for the claim that ran
// the command. The caller must save it with the successful command state.
func (n *runtimeOwner) stageReceiptJobDone(pc *runtimev1alpha1.PipelineConfig, commandID string, claim *runtimev1alpha1.PipelineControl) (journal.Publication, error) {
	if !stage.CommandReceiptGCEnabled(pc) || !claim.GetInitialized() || claim.GetGeneration() == 0 {
		return journal.Publication{}, nil
	}
	pipeline := pc.GetPipeline()
	if claim.GetPipelineId() != pipeline.GetId() || claim.GetEpoch() != pipeline.GetParameters().GetPositionEpoch() || claim.GetSourceId() != workermodel.SourceID(pc) || !metav1.ValidID(claim.GetLeadership()) {
		return journal.Publication{}, nil
	}
	proof := &runtimev1alpha1.PipelineControl{
		Id:                 metav1.NewID(),
		Kind:               iproto.ControlReceiptJobDone,
		PipelineId:         pipeline.GetId(),
		SourceId:           claim.GetSourceId(),
		Epoch:              claim.GetEpoch(),
		Generation:         claim.GetGeneration(),
		Leadership:         claim.GetLeadership(),
		CorrelationId:      commandID,
		Initialized:        true,
		SnapshotGeneration: claim.SnapshotGeneration,
	}
	envelope, err := n.encoder.Envelope(runtimev1alpha1.KindControl, proof.PipelineId, n.state.Config.GetRevision(), proof)
	if err != nil {
		return journal.Publication{}, err
	}
	// This proof belongs to the durable outcome and must survive a new claim.
	job, _, err := n.stagePublication(iproto.ControlRoute(proof.PipelineId), envelope, pc.GetToken(), "")
	if err != nil {
		return journal.Publication{}, &receiptJobCompletionError{err}
	}
	return job, nil
}

func (n *runtimeOwner) saveReceiptJobDone(job journal.Publication) error {
	if err := n.save(); err != nil {
		if job.ID != "" {
			return &receiptJobCompletionError{err}
		}
		return err
	}
	if job.ID != "" {
		n.enqueue(job)
	}
	return nil
}

// A temporary outbox or store failure retries finalization without scanning or
// loading the command's rows again.
type receiptJobCompletionError struct{ error }

func (e *receiptJobCompletionError) Unwrap() error { return e.error }

func retryReceiptJobCompletion(ctx context.Context, finish func() error) error {
	for {
		err := finish()
		if _, retry := errors.AsType[*receiptJobCompletionError](err); !retry {
			return err
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
