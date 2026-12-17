// Package source owns source collection and inspection through explicit owner callbacks.
package source

import (
	"context"
	"errors"
	"sync"
	"time"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/node/worker"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// Processor owns one source reader and its database resources.
type Processor interface {
	SetReplayWindow(string) error
	CurrentPosition(context.Context) (*corev1alpha1.Position, error)
	RunSourceWithPending(context.Context, *corev1alpha1.Position, *datav1alpha1.DataBatch, func(context.Context, *datav1alpha1.DataBatch) error) error
	ExtractBatch(context.Context, *datav1alpha1.DataBatch) (*datav1alpha1.DataBatch, *telemetryv1alpha1.Metric, error)
	Close() error
}

// DefaultInflightBytes bounds the sum of encoded inputs admitted by Select.
// Extract and Transform may change the size of a batch.
const DefaultInflightBytes = 256 << 20

// Config supplies the source's pipeline snapshot, revision and engine factory.
// Each Factory call receives an independent pipeline copy it may retain or modify.
type Config struct {
	Pipeline *runtimev1alpha1.PipelineConfig
	Revision uint64
	// ReadContext ends on a live key correction. The lease and the
	// extraction window stay active until all admitted batches drain.
	ReadContext context.Context
	Factory     func(*runtimev1alpha1.PipelineConfig) (Processor, error)
	// InflightBytes bounds the encoded size of the batches in the pending window; zero
	// means DefaultInflightBytes. A batch larger than the bound is still admitted, alone.
	InflightBytes int
}

// Callbacks exchange owned values with the node owner while respecting caller cancellation.
// Forward keeps the owner's five-minute bound; Enqueue bounds admission to fifteen seconds.
// The source immediately waits for Enqueue completion with a five-minute bound,
// including when no later source events arrive to fill its pending window.
type Callbacks struct {
	Lookup        func(context.Context, string, uint64) (worker.View, error)
	Barrier       func(context.Context, *runtimev1alpha1.PipelineConfig, uint64, transport.Lease) (worker.View, error)
	Recover       func(context.Context, *runtimev1alpha1.PipelineConfig, uint64, transport.CheckpointLease) (uint64, error)
	Compact       func(context.Context, *runtimev1alpha1.PipelineConfig, uint64, transport.CheckpointLease, *runtimev1alpha1.PipelineControl) error
	Claim         func(context.Context, *runtimev1alpha1.PipelineConfig, uint64, transport.Lease, *corev1alpha1.Position, uint64) (*runtimev1alpha1.PipelineControl, error)
	Forward       func(context.Context, *datav1alpha1.DataBatch, uint64, *runtimev1alpha1.PipelineControl) error
	Reserve       func(context.Context, *datav1alpha1.DataBatch, uint64, *runtimev1alpha1.PipelineControl) error
	Enqueue       func(context.Context, *datav1alpha1.DataBatch, uint64, *runtimev1alpha1.PipelineControl) (func(context.Context) error, error)
	Telemetry     func(context.Context, worker.Telemetry) error
	ReportFailure func(context.Context, string, string, error, worker.Failure)
}

// Worker owns its configuration and one Select lease lifecycle.
type Worker struct {
	gapMu         sync.Mutex
	nextGap       time.Time
	readContext   context.Context
	config        *runtimev1alpha1.PipelineConfig
	revision      uint64
	factory       func(*runtimev1alpha1.PipelineConfig) (Processor, error)
	callbacks     Callbacks
	leasing       transport.LeaseBus
	inflightBytes int
}

// Run acquires a source lease, executes its reader and reports an uncanceled failure.
func (w *Worker) Run(ctx context.Context) error {
	var err error
	if w.leasing != nil {
		err = w.leasing.WithLease(ctx, "source."+w.config.Pipeline.Id, func(ctx context.Context, publisher transport.Lease) error {
			return w.runSelected(ctx, publisher)
		})
	} else {
		err = w.runSelected(ctx, nil)
	}
	if w.readContext != nil && w.readContext.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	if err != nil && ctx.Err() == nil {
		w.callbacks.ReportFailure(ctx, w.config.Pipeline.Id, "select", err, worker.Failure{Revision: w.revision, SourceID: worker.SourceID(w.config)})
	}
	return err
}

// New copies the pipeline before it crosses into source execution.
func New(config Config, callbacks Callbacks, bus transport.Bus) (*Worker, error) {
	if callbacks.Lookup == nil || callbacks.Barrier == nil || callbacks.Recover == nil || callbacks.Compact == nil || callbacks.Claim == nil || callbacks.Forward == nil || callbacks.Reserve == nil || callbacks.Enqueue == nil || callbacks.Telemetry == nil || callbacks.ReportFailure == nil {
		return nil, errors.New("source execution callbacks are required")
	}
	owned := config.Pipeline.DeepCopy()
	if config.Factory == nil {
		config.Factory = func(config *runtimev1alpha1.PipelineConfig) (Processor, error) { return engine.New(config) }
	}
	leasing, _ := bus.(transport.LeaseBus)
	inflightBytes := config.InflightBytes
	if inflightBytes <= 0 {
		inflightBytes = DefaultInflightBytes
	}
	return &Worker{readContext: config.ReadContext, config: owned, revision: config.Revision, factory: config.Factory, callbacks: callbacks, leasing: leasing, inflightBytes: inflightBytes}, nil
}
