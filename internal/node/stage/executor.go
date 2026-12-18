// Package stage executes authenticated target-pipeline deliveries through owner callbacks.
package stage

import (
	"context"
	"errors"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/node/publication"
	"xdts.io/mysql/internal/node/worker"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// Processor owns the engine instance used by a target pipeline worker.
type Processor interface {
	TransformBatch(context.Context, *datav1alpha1.DataBatch) (*datav1alpha1.DataBatch, *telemetryv1alpha1.Metric, error)
	LoadBatch(context.Context, *datav1alpha1.DataBatch) (*telemetryv1alpha1.Metric, error)
	Close() error
}

// Retirer is a Processor that keeps records of the batches it loaded, and lets go of those that the
// committed checkpoint of the pipeline has passed. The checkpoint is the node's mirror of it.
type Retirer interface {
	Retire(context.Context, *runtimev1alpha1.PipelineControl) error
}

// Config fixes node identity and optional engine construction for this executor.
// Each Factory call receives an independent pipeline copy it may retain or modify.
type Config struct {
	NodeID  string
	Factory func(*runtimev1alpha1.PipelineConfig) (Processor, error)
}

// ReceiptCheckpoint is a durable view of the target's collection authority.
type ReceiptCheckpoint struct {
	Config     *runtimev1alpha1.PipelineConfig
	Revision   uint64
	Control    *runtimev1alpha1.PipelineControl
	Completion *runtimev1alpha1.PipelineControl
}

// Callbacks exchange independent values with the node's runtime owner.
// Lookup and journal calls retain the owner's bounded request context.
type Callbacks struct {
	Lookup            func(context.Context, string, uint64) (worker.View, error)
	Mirror            func(context.Context, *runtimev1alpha1.PipelineConfig, uint64, uint64, string) (*runtimev1alpha1.PipelineControl, error)
	ReceiptCheckpoint func(context.Context, string) (ReceiptCheckpoint, error)
	ReadJournal       func(context.Context, string, *datav1alpha1.DataBatch) (journal.Record, error)
	CommitJournal     func(context.Context, string, journal.Record, worker.Telemetry, *datav1alpha1.DataBatch) (journal.Record, error)
	ValidateLoad      func(context.Context, *datav1alpha1.DataBatch) (bool, error)
	BeforeLoad        func(context.Context, *runtimev1alpha1.PipelineConfig) error
	ReportFailure     func(context.Context, string, string, error, worker.Failure)
}

// Executor binds immutable dependencies and an optional subscription worker.
type Executor struct {
	queue     *queueWorker
	nodeID    string
	factory   func(*runtimev1alpha1.PipelineConfig) (Processor, error)
	callbacks Callbacks
	encoder   *publication.Encoder
	sender    *publication.Sender
}

// New validates the callback boundary and binds independently owned execution.
func New(config Config, callbacks Callbacks, encoder *publication.Encoder, sender *publication.Sender) (*Executor, error) {
	if !metav1.ValidID(config.NodeID) || callbacks.Lookup == nil || callbacks.Mirror == nil || callbacks.ReadJournal == nil || callbacks.CommitJournal == nil || callbacks.ValidateLoad == nil || callbacks.ReportFailure == nil || encoder == nil || sender == nil {
		return nil, errors.New("stage execution dependencies are required")
	}
	if config.Factory == nil {
		config.Factory = func(config *runtimev1alpha1.PipelineConfig) (Processor, error) { return engine.New(config) }
	}
	return &Executor{nodeID: config.NodeID, factory: config.Factory, callbacks: callbacks, encoder: encoder, sender: sender}, nil
}
