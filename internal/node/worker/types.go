// Package worker defines independent values exchanged by node execution components.
package worker

import (
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// View is an owned snapshot returned by the node's runtime owner.
type View struct {
	Config   *runtimev1alpha1.PipelineConfig
	Position *corev1alpha1.Position
	Pending  *datav1alpha1.DataBatch
	Control  *runtimev1alpha1.PipelineControl
	Window   []*datav1alpha1.DataBatch
	// ReplayHigh closes the replay window left by a segmented full sync; empty when none is open.
	ReplayHigh string
}

// Telemetry requests one metric and status update under the supplied source claim.
type Telemetry struct {
	Metric  *telemetryv1alpha1.Metric
	Status  *telemetryv1alpha1.NodeStatus
	Control *runtimev1alpha1.PipelineControl
}

// Failure records the execution context of a failed pipeline delivery.
type Failure struct {
	Revision   uint64
	BatchID    string
	SourceID   string
	Position   *corev1alpha1.Position
	Attempts   int
	EventCount int
	Metric     *telemetryv1alpha1.Metric
}

// SourceID identifies the source instance used by a resolved pipeline mapping.
func SourceID(config *runtimev1alpha1.PipelineConfig) string {
	if len(config.Pairs) > 0 {
		return config.Pairs[0].Source.Id
	}
	return ""
}
