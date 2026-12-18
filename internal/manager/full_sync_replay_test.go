package manager

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"xdts.io/mysql/internal/engine/database"
	statemodel "xdts.io/mysql/internal/manager/state"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const replayTestSID = "5a0d2f0e-5ec0-4e69-8e1b-138244ad5abc:"

func replayTestPosition(interval string) *corev1alpha1.Position {
	return &corev1alpha1.Position{Gtid: replayTestSID + interval}
}

func TestBoundedFullSyncProgress(t *testing.T) {
	command := &runtimev1alpha1.Command{
		Id: "full", NodeId: "source", PipelineId: "pipe", Action: "full-sync", Status: "PENDING",
		FullSyncCompletion: runtimev1alpha1.FullSyncKeepPaused,
	}
	snapshot := statemodel.NewSnapshot()
	snapshot.Commands = append(snapshot.Commands, command)
	m := Manager{state: statemodel.State{Snapshot: snapshot, Outbox: []statemodel.OutboundMessage{{ID: command.Id, NodeID: command.NodeId, Kind: runtimev1alpha1.KindCommand}}}}
	envelope := &runtimev1alpha1.Envelope{NodeId: command.NodeId, PipelineId: command.PipelineId}
	now := time.Now().UTC()
	progress := &runtimev1alpha1.FullSyncProgress{
		Attempt: 1, Stage: "REPLAYING", Tables: 1, ScannedRows: 30, LoadedRows: 30, TotalBatches: 3, CompletedBatches: 3,
		ReplayGoal: replayTestSID + "1-20", ReplayRead: replayTestPosition("1-20"), ReplayApplied: replayTestPosition("1-18"), BlockingBatchId: "load-19",
	}
	ack := &runtimev1alpha1.Ack{Id: command.Id, FullSync: progress}
	if response, changed := m.handleCommandAcknowledgment(envelope, ack, now); response.Status != http.StatusOK || !changed || command.Status != "RUNNING" || !m.state.Outbox[0].AcceptedAt.Equal(now) {
		t.Fatalf("replaying was not accepted: %v; command=%v", response, command)
	}
	older := &runtimev1alpha1.Ack{Id: command.Id, FullSync: &runtimev1alpha1.FullSyncProgress{Attempt: 2, Stage: "STREAMING"}}
	if response, changed := m.handleCommandAcknowledgment(envelope, older, now); response.Status != http.StatusOK || changed || command.FullSync.Stage != "REPLAYING" {
		t.Fatalf("late streaming report regressed replaying: %v; command=%v", response, command)
	}
	older.FullSync = progress.DeepCopy()
	older.FullSync.ReplayApplied = replayTestPosition("1-17")
	if response, changed := m.handleCommandAcknowledgment(envelope, older, now); response.Status != http.StatusOK || changed || command.FullSync.GetReplayApplied().GetGtid() != replayTestSID+"1-18" {
		t.Fatalf("late replay report regressed the committed position: %v; command=%v", response, command)
	}
	resumed := &runtimev1alpha1.Ack{Id: command.Id, FullSync: progress.DeepCopy()}
	resumed.FullSync.Attempt = 2
	resumed.FullSync.ReplayRead = replayTestPosition("1-18")
	if response, changed := m.handleCommandAcknowledgment(envelope, resumed, now); response.Status != http.StatusOK || !changed || command.FullSync.GetReplayRead().GetGtid() != replayTestSID+"1-18" {
		t.Fatalf("resumed attempt did not start reading from the committed checkpoint: %v; command=%v", response, command)
	}
	for _, test := range []struct {
		name         string
		goal         string
		committed    string
		acknowledged string
	}{
		{"goal changed", "1-19", "1-20", "1-20"},
		{"source had not reached the goal", "1-20", "1-20", "1-19"},
		{"target had not reached the goal", "1-20", "1-19", "1-20"},
		{"completion would skip an uncommitted transaction", "1-20", "1-20", "1-21"},
		{"target claimed more than source read", "1-20", "1-21", "1-21"},
	} {
		t.Run(test.name, func(t *testing.T) {
			terminal := progress.DeepCopy()
			terminal.Attempt = 2
			terminal.Stage = "COMPLETED"
			terminal.BlockingBatchId = ""
			terminal.ReplayGoal = replayTestSID + test.goal
			terminal.ReplayApplied = replayTestPosition(test.committed)
			ack := &runtimev1alpha1.Ack{Id: command.Id, FullSync: terminal, Success: true, Position: replayTestPosition(test.acknowledged)}
			if response, changed := m.handleCommandAcknowledgment(envelope, ack, now); response.Status != http.StatusBadRequest || changed || command.Status != "RUNNING" {
				t.Fatalf("invalid completion was accepted: %v; command=%v", response, command)
			}
		})
	}
}

func TestBoundedFullSyncCompletion(t *testing.T) {
	for _, test := range []struct {
		name       string
		completion string
		addSibling bool
		channel    string
		status     string
	}{
		{"keep paused", runtimev1alpha1.FullSyncKeepPaused, false, "PAUSE", "SUCCEEDED"},
		{"start incremental", runtimev1alpha1.FullSyncStartIncremental, false, "START", "SUCCEEDED"},
		{"sibling added during replay", runtimev1alpha1.FullSyncStartIncremental, true, "PAUSE", "FAILED"},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := boundedFullSyncManager(t)
			snapshot := m.state.Snapshot
			pipeline := snapshot.Pipelines[0]
			command := &runtimev1alpha1.Command{
				PipelineId: pipeline.Id, Action: "full-sync", FullSyncCompletion: test.completion,
			}
			if err := m.queueCommand(command, "src", "admin", snapshot.Revision); err != nil {
				t.Fatal(err)
			}
			if test.addSibling {
				sibling := pipeline.DeepCopy()
				sibling.Id, sibling.Name = "sibling", "Sibling"
				snapshot.Pipelines = append(snapshot.Pipelines, sibling)
				m.state.PipelineSecrets[sibling.Id] = testNodeSecret
			}
			envelope := &runtimev1alpha1.Envelope{NodeId: command.NodeId, PipelineId: command.PipelineId}
			ack := &runtimev1alpha1.Ack{
				Id: command.Id, Success: true, Position: replayTestPosition("1-20"),
				FullSync: &runtimev1alpha1.FullSyncProgress{
					Attempt: 1, Stage: "COMPLETED", ReplayGoal: replayTestSID + "1-20", ReplayRead: replayTestPosition("1-20"), ReplayApplied: replayTestPosition("1-20"),
				},
			}
			now := time.Now().UTC()
			if response, changed := m.handleCommandAcknowledgment(envelope, ack, now); response.Status != http.StatusOK || !changed {
				t.Fatalf("completion was not handled: %v", response)
			}
			snapshot = m.state.Snapshot
			if snapshot.Revision != 2 || snapshot.Channels[0].Status != test.channel || !snapshot.Pipelines[0].CheckpointInitialized || snapshot.Commands[0].Status != test.status {
				t.Fatalf("unexpected handoff revision=%d channel=%s checkpoint=%t command=%v", snapshot.Revision, snapshot.Channels[0].Status, snapshot.Pipelines[0].CheckpointInitialized, snapshot.Commands[0])
			}
			if test.addSibling && snapshot.Pipelines[1].CheckpointInitialized {
				t.Fatal("completion initialized a sibling pipeline's checkpoint")
			}
			config := m.configurationAt(pipeline.Id, snapshot.Revision).GetConfig()
			if config.GetChannel().GetStatus() != test.channel || !config.GetPipeline().GetCheckpointInitialized() {
				t.Fatalf("unexpected published configuration: %v", config)
			}
			if response, changed := m.handleCommandAcknowledgment(envelope, ack, now); response.Status != http.StatusOK || changed || m.state.Snapshot.Revision != 2 {
				t.Fatalf("duplicate acknowledgment affected the handoff: %v", response)
			}
		})
	}
}

func TestBoundedFullSyncSubmission(t *testing.T) {
	for _, test := range []struct {
		name       string
		completion string
		capable    bool
		addSibling bool
		noServerID bool
		status     int32
	}{
		{"legacy source", "", false, false, false, http.StatusAccepted},
		{"legacy source with explicit action", runtimev1alpha1.FullSyncKeepPaused, false, false, false, http.StatusConflict},
		{"invalid action", "START", true, false, false, http.StatusBadRequest},
		{"explicit keep paused", runtimev1alpha1.FullSyncKeepPaused, true, true, false, http.StatusAccepted},
		{"explicit keep paused without server id", runtimev1alpha1.FullSyncKeepPaused, true, false, true, http.StatusConflict},
		{"explicit start", runtimev1alpha1.FullSyncStartIncremental, true, false, false, http.StatusAccepted},
		{"explicit start with sibling", runtimev1alpha1.FullSyncStartIncremental, true, true, false, http.StatusConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := boundedFullSyncManager(t)
			snapshot := m.state.Snapshot
			if test.noServerID {
				snapshot.Pipelines[0].Parameters.ServerId = 0
			}
			if test.capable {
				snapshot.Nodes[0].System = &corev1alpha1.SystemInfo{Capabilities: []string{runtimev1alpha1.CapabilityBoundedFullSync}}
			}
			if test.addSibling {
				sibling := snapshot.Pipelines[0].DeepCopy()
				sibling.Id, sibling.Name = "sibling", "Sibling"
				snapshot.Pipelines = append(snapshot.Pipelines, sibling)
			}
			command := &runtimev1alpha1.Command{Action: "full-sync", PipelineId: "pipeline", FullSyncCompletion: test.completion}
			body, err := json.Marshal(command)
			if err != nil {
				t.Fatal(err)
			}
			req := &runtimev1alpha1.Request{Resource: "nodes/commands", Method: http.MethodPost, Id: "src", Body: body}
			if response, changed := m.handleCommandRequest(req); response.Status != test.status || changed != (test.status == http.StatusAccepted) {
				t.Fatalf("unexpected submission response: %v", response)
			}
			if test.status == http.StatusAccepted {
				message := m.state.Outbox[len(m.state.Outbox)-1]
				envelope, err := runtimev1alpha1.DecodeEnvelope(message.Body)
				if err != nil {
					t.Fatal(err)
				}
				var wire runtimev1alpha1.Command
				if err := envelope.DecodePayload(&wire); err != nil || wire.FullSyncCompletion != test.completion {
					t.Fatalf("missing full sync completion from signed command: %q (%v)", wire.FullSyncCompletion, err)
				}
			}
		})
	}
}

func TestBoundedFullSyncStartRequiresChannelWrite(t *testing.T) {
	snapshot := statemodel.NewSnapshot()
	snapshot.Roles = append(snapshot.Roles, &corev1alpha1.AccessRole{Id: "sync", Permissions: map[string]string{"fullsync": "write", "channels": "read"}})
	req := &runtimev1alpha1.Request{Resource: "nodes/commands", Method: http.MethodPost, Body: []byte(`{"action":"full-sync","full_sync_completion":"START_INCREMENTAL"}`)}
	if allowed(snapshot, "sync", req) || !allowed(snapshot, "OPERATOR", req) || !allowed(snapshot, "ADMIN", req) {
		t.Fatal("automatic start did not enforce channel write permission")
	}
	req.Body = []byte(`{"action":"full-sync","full_sync_completion":"KEEP_PAUSED"}`)
	if !allowed(snapshot, "sync", req) {
		t.Fatal("keep paused should require only full sync write permission")
	}
	snapshot.Roles[0].Permissions["channels"] = "write"
	req.Body = []byte(`{"action":"full-sync","full_sync_completion":"START_INCREMENTAL"}`)
	if !allowed(snapshot, "sync", req) {
		t.Fatal("full sync and channel writes together should permit automatic start")
	}
}

func TestSnapshotResumeNegotiatedAtSubmission(t *testing.T) {
	for _, test := range []struct {
		name       string
		atomic     bool
		legacyLoad bool
		lua        bool
		luaSelect  bool
		luaLoad    bool
		mode       string
		bounded    bool
		consistent bool
		want       bool
	}{
		{name: "compatible segmented", atomic: true, want: true},
		{name: "mixed nodes", atomic: true, legacyLoad: true},
		{name: "local receipts"},
		{name: "scripted mapping with compatible source", atomic: true, lua: true, luaSelect: true, want: true},
		{name: "scripted mapping with legacy source", atomic: true, lua: true, luaLoad: true},
		{name: "scripted mapping with legacy target", atomic: true, lua: true, luaSelect: true, legacyLoad: true},
		{name: "strict snapshot", atomic: true, mode: "consistent_snapshot"},
		{name: "compatible bounded strict snapshot", atomic: true, mode: "consistent_snapshot", bounded: true, consistent: true, want: true},
		{name: "strict snapshot keeps older Select compatible", atomic: true, mode: "consistent_snapshot", bounded: true},
		{name: "strict snapshot keeps older Load compatible", atomic: true, mode: "consistent_snapshot", bounded: true, consistent: true, legacyLoad: true},
		{name: "legacy unbounded strict snapshot", atomic: true, mode: "consistent_snapshot", consistent: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := boundedFullSyncManager(t)
			snapshot := m.state.Snapshot
			pipeline := snapshot.Pipelines[0]
			pipeline.Parameters.FullsyncMode = test.mode
			archived := m.state.Configurations[0].Config
			archived.Pipeline.Parameters.FullsyncMode = test.mode
			if test.atomic {
				properties := map[string]string{database.AtomicReceiptSchemaProperty: "xdts_meta"}
				snapshot.Sources[1].Properties = properties
				archived.Pairs[0].Target.Properties = properties
			}
			if test.lua {
				program := &corev1alpha1.Script{Id: "filter", Script: "function process(row) return true end"}
				snapshot.Scripts = append(snapshot.Scripts, program)
				snapshot.Mappings[0].ScriptId = program.Id
				archived.Pairs[0].Pair.ScriptId = program.Id
				archived.Pairs[0].Script = program
			}
			for _, node := range snapshot.Nodes {
				if test.legacyLoad && node.Id == pipeline.LoadNodes[0] {
					continue
				}
				node.System = &corev1alpha1.SystemInfo{Capabilities: []string{runtimev1alpha1.CapabilitySnapshotResume}}
				if test.bounded && node.Id == pipeline.SelectNodes[0] {
					node.System.Capabilities = append(node.System.Capabilities, runtimev1alpha1.CapabilityBoundedFullSync)
				}
				if test.consistent && node.Id == pipeline.SelectNodes[0] {
					node.System.Capabilities = append(node.System.Capabilities, runtimev1alpha1.CapabilityConsistentSnapshotResume)
				}
				if test.luaSelect && node.Id == pipeline.SelectNodes[0] || test.luaLoad && node.Id == pipeline.LoadNodes[0] {
					node.System.Capabilities = append(node.System.Capabilities, runtimev1alpha1.CapabilitySnapshotResumeLua)
				}
			}
			body := []byte(`{"action":"full-sync","pipeline_id":"pipeline"}`)
			if test.bounded {
				body = []byte(`{"action":"full-sync","pipeline_id":"pipeline","full_sync_completion":"KEEP_PAUSED"}`)
			}
			response, changed := m.handleCommandRequest(&runtimev1alpha1.Request{
				Resource: "nodes/commands", Method: http.MethodPost, Id: "src",
				Body: body,
			})
			if !changed || response.Status != http.StatusAccepted {
				t.Fatalf("full sync submission failed: %v", response)
			}
			message := m.state.Outbox[len(m.state.Outbox)-1]
			envelope, err := runtimev1alpha1.DecodeEnvelope(message.Body)
			if err != nil {
				t.Fatal(err)
			}
			if got := envelope.GetCommand().GetSnapshotResume(); got != test.want {
				t.Fatalf("snapshot resume = %t, want %t", got, test.want)
			}
		})
	}
}

func boundedFullSyncManager(t *testing.T) *Manager {
	t.Helper()
	s := statemodel.NewSnapshot()
	s.Revision = 1
	s.Users = append(s.Users, &corev1alpha1.User{Id: "admin", Username: "admin", Role: "ADMIN", Enabled: true})
	s.Nodes = append(s.Nodes,
		&corev1alpha1.Node{Id: "src", Name: "Source", Enabled: true, Status: "ONLINE", LastSeen: metav1.Timestamp(time.Now()), ConfigRevision: s.Revision, Advertise: "tls://src:9443", Listen: ":9443"},
		&corev1alpha1.Node{Id: "dst", Name: "Target", Enabled: true, Status: "ONLINE", LastSeen: metav1.Timestamp(time.Now()), ConfigRevision: s.Revision, Advertise: "tls://dst:9443", Listen: ":9443"},
	)
	s.Sources = append(s.Sources,
		&corev1alpha1.DataSource{Id: "db1", Name: "Source", Host: "source", Port: 3306, NodeId: "src", Username: "sync"},
		&corev1alpha1.DataSource{Id: "db2", Name: "Target", Host: "target", Port: 3306, NodeId: "dst", Username: "sync"},
	)
	s.Mappings = append(s.Mappings, &corev1alpha1.Mapping{Id: "mapping", Name: "Mapping", ColumnMode: "INCLUDE",
		SourceTable: &corev1alpha1.TableConfig{Schema: "src", Name: "row"},
		TargetTable: &corev1alpha1.TableConfig{Schema: "dst", Name: "row"},
	})
	s.Channels = append(s.Channels, &corev1alpha1.Channel{Id: "channel", Name: "Channel", Status: "PAUSE", SyncMode: "FIELD", SyncConsistency: "BASE"})
	p := &corev1alpha1.Pipeline{
		Id: "pipeline", Name: "Pipeline", ChannelId: "channel", SourceId: "db1", TargetId: "db2",
		SelectNodes: []string{"src"}, ExtractNodes: []string{"src"}, LoadNodes: []string{"dst"}, MappingIds: []string{"mapping"},
		Parameters: &corev1alpha1.PipelineParameters{SelectorMode: "BINLOG", ServerId: 50, BatchSize: 100, Parallelism: 1, PollIntervalMs: 100, ConflictPolicy: "UPSERT"},
	}
	s.Pipelines = append(s.Pipelines, p)
	m := &Manager{config: &corev1alpha1.ManagerBootstrap{HeartbeatTimeout: new("1m")}, state: statemodel.State{
		Snapshot: s, NodeSecrets: map[string]string{"src": testNodeSecret, "dst": testNodeSecret},
		PipelineSecrets: map[string]string{p.Id: testNodeSecret},
	}}
	config, err := m.pipelineConfiguration(p)
	if err != nil {
		t.Fatal(err)
	}
	m.archivePipelineConfiguration(config, s.Revision)
	return m
}
