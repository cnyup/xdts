package node

import (
	"xdts.io/mysql/internal/iproto"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// commandForState removes inspection credentials before persistence and discards key lists
// once the command finishes. Redelivering the result requires neither.
func commandForState(cmd *runtimev1alpha1.Command) *runtimev1alpha1.Command {
	kept := iproto.CloneMessage(cmd)
	kept.SourceConfig = nil
	if kept.Status != "running" {
		kept.Keys = nil
	}
	return kept
}
