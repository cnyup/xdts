package manager

import (
	"strings"
	"testing"

	statemodel "xdts.io/mysql/internal/manager/state"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetry "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func TestRepairPublicationKeyEvidence(t *testing.T) {
	command := &runtime.Command{Id: "command", Action: "delete-keys", Keys: []*runtime.KeyTuple{{Values: []string{strings.Repeat("a", 253)}}}}
	m := Manager{state: statemodel.State{Snapshot: statemodel.NewSnapshot()}}
	if m.validKeyPublication(command) {
		t.Fatal("an unverified legacy repair key was accepted")
	}
	m.state.Snapshot.Audit = []*telemetry.AuditRecord{{Resource: "commands/other", UserId: "admin"}, {Resource: "commands/command"}}
	if m.validKeyPublication(command) {
		t.Fatal("a manager-issued key or unrelated audit record was accepted")
	}
	m.state.Snapshot.Audit[1].UserId = "admin"
	if !m.validKeyPublication(command) {
		t.Fatal("an explicitly supplied legacy key was rejected")
	}
	m.state.Snapshot.Audit = nil
	command.Keys[0].Values[0] = strings.Repeat("a", 252)
	if !m.validKeyPublication(command) {
		t.Fatal("a short key was rejected")
	}
}
