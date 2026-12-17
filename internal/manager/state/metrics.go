package state

import (
	"encoding/json"
	"strings"

	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// MetricStreamKey identifies one node, pipeline, stage and cumulative epoch.
func MetricStreamKey(metric *telemetryv1alpha1.Metric) string {
	key, _ := json.Marshal([]string{metric.NodeId, metric.PipelineId, strings.ToLower(metric.Stage), metric.CounterEpoch})
	return string(key)
}

// MetricStageKey groups cumulative epochs from the same node, pipeline and stage.
func MetricStageKey(metric *telemetryv1alpha1.Metric) string {
	key, _ := json.Marshal([]string{metric.NodeId, metric.PipelineId, strings.ToLower(metric.Stage)})
	return string(key)
}
