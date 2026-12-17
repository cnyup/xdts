package source

import (
	"context"
	"errors"
	"strings"
	"time"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/iproto"
	core "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// InspectorProcessor performs node-local source connectivity and metadata checks.
type InspectorProcessor interface {
	InspectSource(context.Context, string, string, string, string) (*runtimev1alpha1.MetadataResult, error)
	CurrentPosition(context.Context) (*core.Position, error)
	InspectKeys(context.Context, string, string) (*runtimev1alpha1.MetadataResult, error)
	TestSource(context.Context) error
	Close() error
}

// Inspector owns one command/configuration snapshot and its bounded execution.
type Inspector struct {
	command *runtimev1alpha1.Command
	config  *runtimev1alpha1.PipelineConfig
	exists  bool
	factory func(*runtimev1alpha1.PipelineConfig) (InspectorProcessor, error)
}

// Run returns a completed command value after at most five minutes of source I/O.
func (i *Inspector) Run(ctx context.Context) *runtimev1alpha1.Command {
	limit := 5 * time.Minute
	if runtimev1alpha1.PipelineInspection(i.command.Action) {
		limit = 15 * time.Second
	}
	workCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	result := iproto.CloneMessage(i.command)
	result.Status = "failed"
	result.Message = "command pipeline or source is unavailable"
	if i.exists {
		processor, err := i.factory(i.config.DeepCopy())
		if err == nil {
			if i.command.Action == "read-position" {
				result.Position, err = processor.CurrentPosition(workCtx)
				if err == nil && result.Position.IsZero() {
					err = errors.New("source position unavailable")
				}
				if err == nil {
					result.Status, result.Message = "completed", "source position read"
				}
			} else if i.command.Action == "key-tables" || i.command.Action == "key-columns" {
				result.Metadata, err = processor.InspectKeys(workCtx, i.command.Schema, i.command.Table)
				if err == nil {
					result.Status, result.Message = "completed", "pipeline key metadata retrieved"
				}
			} else if strings.HasPrefix(i.command.Action, "list-") {
				result.Metadata, err = processor.InspectSource(workCtx, i.command.SourceId, i.command.Schema, i.command.Table, i.command.Action)
				if err == nil {
					result.Status = "completed"
					result.Message = "source metadata retrieved"
				}
			} else if i.command.Action == "test-source" {
				err = processor.TestSource(workCtx)
				if err == nil {
					result.Status = "completed"
					result.Message = "database connection succeeded"
				}
			} else {
				err = errors.New("unsupported source inspection command")
			}
			processor.Close()
		}
		if err != nil {
			result.Position, result.Metadata = nil, nil
			result.Message = err.Error()
		}
	}
	result.CompletedAt = metav1.Timestamp(time.Now().UTC())
	return result
}

// NewInspector copies command and configuration before entering a command worker.
// Each factory call receives another owned copy of the configuration.
func NewInspector(command *runtimev1alpha1.Command, config *runtimev1alpha1.PipelineConfig, exists bool, factory func(*runtimev1alpha1.PipelineConfig) (InspectorProcessor, error)) (*Inspector, error) {
	ownedCommand := command.DeepCopy()
	ownedConfig := config.DeepCopy()
	if factory == nil {
		factory = func(config *runtimev1alpha1.PipelineConfig) (InspectorProcessor, error) { return engine.New(config) }
	}
	return &Inspector{command: ownedCommand, config: ownedConfig, exists: exists, factory: factory}, nil
}
