package v1alpha1

import "reflect"

// Older storage readers reject unknown keys. Leave fields for negotiated
// workflows absent when the pipeline uses the legacy protocol.
func omitZeroMessageJSONField(message reflect.Type, field string) bool {
	switch field {
	case "target_ordered":
		return message.Name() == "PipelineConfig" && message.PkgPath() == "xdts.io/mysql/proto/runtime/v1alpha1"
	case "full_sync_completion", "snapshot_resume":
		return message.Name() == "Command" && message.PkgPath() == "xdts.io/mysql/proto/runtime/v1alpha1"
	case "replay_goal", "replay_read", "replay_applied", "blocking_batch_id":
		return message.Name() == "FullSyncProgress" && message.PkgPath() == "xdts.io/mysql/proto/runtime/v1alpha1"
	case "window_sequence", "snapshot_generation":
		switch message.Name() {
		case "DataBatch":
			return message.PkgPath() == "xdts.io/mysql/proto/data/v1alpha1"
		case "PipelineControl":
			return message.PkgPath() == "xdts.io/mysql/proto/runtime/v1alpha1"
		}
	}
	return false
}
