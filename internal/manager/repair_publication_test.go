package manager

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"xdts.io/mysql/internal/iproto"
	statemodel "xdts.io/mysql/internal/manager/state"
	core "xdts.io/mysql/proto/core/v1alpha1"
	meta "xdts.io/mysql/proto/meta/v1"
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
	if m.validKeyPublication(command) {
		t.Fatal("a plain delete with no user provenance was accepted")
	}
	command.Action = runtime.RepairDeleteKeys
	if !m.validKeyPublication(command) {
		t.Fatal("a guarded delete with a short key was rejected")
	}
	command.Keys[0].Values[0] = strings.Repeat("a", 253)
	if m.validKeyPublication(command) {
		t.Fatal("a guarded delete with a possibly truncated key was accepted")
	}
	command.Action = "sync-keys"
	if m.validKeyPublication(command) {
		t.Fatal("a repair sync with a possibly truncated key was accepted")
	}
	command.Keys[0].Values[0] = "1"
	if !m.validKeyPublication(command) {
		t.Fatal("a repair sync with a short key was rejected")
	}
}

func TestRepairDeleteUsesGuardedWireAction(t *testing.T) {
	for _, test := range []struct {
		name, userID, action string
		capable, allowed     bool
	}{
		{"guarded", "", runtime.RepairDeleteKeys, true, true},
		{"selector lacks guard", "", runtime.RepairDeleteKeys, false, false},
		{"explicit", "admin", "delete-keys", false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			snapshot := statemodel.NewSnapshot()
			node := &core.Node{Id: "src", Enabled: true, System: &core.SystemInfo{}}
			if test.capable {
				node.System.Capabilities = []string{runtime.CapabilityVerifyRepairDelete}
			}
			snapshot.Nodes = []*core.Node{node}
			snapshot.Pipelines = []*core.Pipeline{{Id: "pipeline", SelectNodes: []string{node.Id}}}
			m := Manager{state: statemodel.State{Snapshot: snapshot, NodeSecrets: map[string]string{node.Id: testNodeSecret}}}
			command := &runtime.Command{
				Action: "delete-keys", PipelineId: "pipeline", Schema: "shop", Table: "orders",
				KeyColumns: []string{"id"}, Keys: []*runtime.KeyTuple{{Values: []string{"1"}}},
			}
			if err := m.queueCommand(command, node.Id, test.userID, snapshot.Revision); err != nil {
				t.Fatal(err)
			}
			pending := m.state.Outbox[0]
			envelope, err := runtime.DecodeEnvelope(pending.Body)
			if err != nil {
				t.Fatal(err)
			}
			wire := &runtime.Command{}
			if err = envelope.DecodePayload(wire); err != nil {
				t.Fatal(err)
			}
			if wire.Action != test.action || snapshot.Commands[0].Action != "delete-keys" {
				t.Fatalf("wire action %q, public action %q", wire.Action, snapshot.Commands[0].Action)
			}
			if m.preparePublication(&pending) != test.allowed {
				t.Fatalf("publication allowed = %v, want %v", !test.allowed, test.allowed)
			}
		})
	}
}

func TestRepairDeleteUpgradesLegacyPublicationAtClaim(t *testing.T) {
	for _, test := range []struct {
		name, key, auditUser, wantAction string
		capable, ownsSelect, signed      bool
	}{
		{name: "generated", key: "1", wantAction: runtime.RepairDeleteKeys, capable: true, ownsSelect: true, signed: true},
		{name: "explicit", key: "1", auditUser: "admin", wantAction: "delete-keys", ownsSelect: true, signed: true},
		{name: "incapable node", key: "1", ownsSelect: true, signed: true},
		{name: "possibly truncated", key: strings.Repeat("a", 253), capable: true, ownsSelect: true, signed: true},
		{name: "invalid key", capable: true, ownsSelect: true, signed: true},
		{name: "lost Select ownership", key: "1", capable: true, signed: true},
		{name: "invalid signature", key: "1", capable: true, ownsSelect: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			snapshot := statemodel.NewSnapshot()
			node := &core.Node{Id: "src", Enabled: true, System: &core.SystemInfo{}}
			if test.capable {
				node.System.Capabilities = []string{runtime.CapabilityVerifyRepairDelete}
			}
			pipeline := &core.Pipeline{Id: "pipeline"}
			if test.ownsSelect {
				pipeline.SelectNodes = []string{node.Id}
			}
			command := &runtime.Command{
				Id: meta.NewID(), Action: "delete-keys", Status: "PENDING", NodeId: node.Id, PipelineId: pipeline.Id,
				Schema: "shop", Table: "orders", KeyColumns: []string{"id"}, Keys: []*runtime.KeyTuple{{Values: []string{test.key}}},
			}
			snapshot.Nodes = []*core.Node{node}
			snapshot.Pipelines = []*core.Pipeline{pipeline}
			snapshot.Commands = []*runtime.Command{command}
			snapshot.Audit = []*telemetry.AuditRecord{{Resource: "commands/" + command.Id, UserId: test.auditUser}}
			envelope, err := runtime.NewEnvelope(runtime.KindCommand, node.Id, pipeline.Id, snapshot.Revision, command)
			if err != nil {
				t.Fatal(err)
			}
			secret := testNodeSecret
			if !test.signed {
				secret += "invalid"
			}
			body, err := envelope.Encode(secret)
			if err != nil {
				t.Fatal(err)
			}
			m := Manager{state: statemodel.State{
				Snapshot: snapshot, NodeSecrets: map[string]string{node.Id: testNodeSecret},
				Outbox: []statemodel.OutboundMessage{{ID: command.Id, NodeID: node.Id, Kind: runtime.KindCommand, Revision: snapshot.Revision,
					Route: iproto.NodeRoute(node.Id, runtime.KindCommand), Body: body}},
			}}
			pending := &m.state.Outbox[0]
			request := &runtime.Request{Id: command.Id}
			response, ok := m.handlePublicationClaimRequest(request)
			if test.wantAction == "" {
				if ok || response.Status != 204 || !bytes.Equal(pending.Body, body) || pending.DispatchToken != "" {
					t.Fatal("an unverifiable command was changed or claimed")
				}
				return
			}
			if !ok || response.Status != 200 || pending.DispatchToken == "" {
				t.Fatal("the publication was not claimed")
			}
			wireEnvelope, err := runtime.DecodeEnvelope(pending.Body)
			if err != nil || !wireEnvelope.Verify(testNodeSecret) {
				t.Fatalf("invalid claimed envelope: %v", err)
			}
			wire := &runtime.Command{}
			if err = wireEnvelope.DecodePayload(wire); err != nil || wire.Action != test.wantAction || wire.Id != command.Id || command.Action != "delete-keys" {
				t.Fatalf("invalid claimed command: %v, %v", wire, err)
			}
			if test.wantAction == "delete-keys" && !bytes.Equal(pending.Body, body) {
				t.Fatal("explicit command was re-signed")
			}
			claimedBody := pending.Body
			pending.DispatchUntil = time.Time{}
			if response, ok = m.handlePublicationClaimRequest(request); !ok || response.Status != 200 || !bytes.Equal(pending.Body, claimedBody) {
				t.Fatal("retry did not reuse the claimed body")
			}
		})
	}
}
