package validation

import (
	"slices"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// NodeOwnsPipelineStage checks the explicit owner of a pipeline stage.
func NodeOwnsPipelineStage(pipeline *corev1alpha1.Pipeline, nodeID, stage string) bool {
	switch stage {
	case "SELECT":
		return slices.Contains(pipeline.SelectNodes, nodeID)
	case "EXTRACT":
		return slices.Contains(pipeline.ExtractNodes, nodeID)
	case "TRANSFORM", "LOAD":
		return slices.Contains(pipeline.LoadNodes, nodeID)
	case "PIPELINE":
		return slices.Contains(pipeline.SelectNodes, nodeID) || slices.Contains(pipeline.ExtractNodes, nodeID) || slices.Contains(pipeline.LoadNodes, nodeID)
	default:
		return false
	}
}
