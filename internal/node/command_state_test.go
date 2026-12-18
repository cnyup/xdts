package node

import (
	"testing"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestRepairDeleteCommandStateUsesCompatibleAction(t *testing.T) {
	command := &runtimev1alpha1.Command{Action: runtimev1alpha1.RepairDeleteKeys, Status: "running"}
	stored := commandForState(command)
	if stored.Action != "delete-keys" || !holdsPipeline(stored.Action) {
		t.Fatalf("stored action cannot hold the pipeline on a standby: %q", stored.Action)
	}
	if command.Action != runtimev1alpha1.RepairDeleteKeys {
		t.Fatal("preparing persisted state changed the action that checks keys before deletion")
	}
}
