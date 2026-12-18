package mysql

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	statemodel "xdts.io/mysql/internal/manager/state"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func TestPipelineConfigurationRoundTrip(t *testing.T) {
	observation := &telemetryv1alpha1.NodeStatus{
		NodeId: "node", PipelineId: "pipeline", Stage: "CONFIGURATION", Status: "BLOCKED", At: metav1.Timestamp(time.Now()),
		ConfigRevision: 8, AppliedConfigRevision: 3, BlockingBatchId: "batch", Message: "awaiting commit",
	}
	snapshot := statemodel.NewSnapshot()
	snapshot.Statuses = append(snapshot.Statuses, observation)
	rows, err := encodeOwnedRows(statemodel.State{Schema: 1, Snapshot: snapshot})
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeRows(rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Snapshot.Statuses) != 1 || !proto.Equal(decoded.Snapshot.Statuses[0], observation) {
		t.Fatalf("observation lost after round trip: %v", decoded.Snapshot.Statuses)
	}
}

func TestBoundedFullSyncCommandRoundTrip(t *testing.T) {
	const sid = "5a0d2f0e-5ec0-4e69-8e1b-138244ad5abc:"
	command := &runtimev1alpha1.Command{
		Id: "command", NodeId: "source", PipelineId: "pipeline", Action: "full-sync", Status: "RUNNING",
		FullSyncCompletion: runtimev1alpha1.FullSyncStartIncremental,
		FullSync: &runtimev1alpha1.FullSyncProgress{
			Stage: "REPLAYING", Attempt: 1, ReplayGoal: sid + "1-20", BlockingBatchId: "load-20",
			ReplayRead: &corev1alpha1.Position{Gtid: sid + "1-20"}, ReplayApplied: &corev1alpha1.Position{Gtid: sid + "1-19"},
		},
	}
	snapshot := statemodel.NewSnapshot()
	snapshot.Commands = append(snapshot.Commands, command)
	rows, err := encodeOwnedRows(statemodel.State{Schema: 1, Snapshot: snapshot})
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeRows(rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Snapshot.Commands) != 1 || !proto.Equal(decoded.Snapshot.Commands[0], command) {
		t.Fatalf("bounded full sync command lost after round trip: %v", decoded.Snapshot.Commands)
	}
}
