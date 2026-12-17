package v1alpha1

// PipelineInspection reads the source through the pipeline's current selector.
// It carries no credentials, takes no lease and never changes a checkpoint.
func PipelineInspection(action string) bool {
	switch action {
	case "read-position", "key-tables", "key-columns":
		return true
	}
	return false
}
