package manager

import (
	"net/http"
	"slices"
	"testing"
	"time"

	statemodel "xdts.io/mysql/internal/manager/state"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func TestTargetOrderNegotiatedOnDrainedStart(t *testing.T) {
	s := statemodel.NewSnapshot()
	s.Revision = 1
	s.Users = append(s.Users, &corev1alpha1.User{Id: "admin", Username: "admin", Role: "ADMIN", Enabled: true})
	capable := &corev1alpha1.SystemInfo{Cpus: 1, Capabilities: []string{runtimev1alpha1.CapabilityTargetOrderedSETL}}
	legacy := &corev1alpha1.SystemInfo{Cpus: 1}
	source := &corev1alpha1.Node{Id: "src", Name: "Source", Enabled: true, Status: "ONLINE", System: capable, Advertise: "tls://src:9443", Listen: ":9443"}
	target := &corev1alpha1.Node{Id: "dst", Name: "Target", Enabled: true, Status: "ONLINE", System: legacy, Advertise: "tls://dst:9443", Listen: ":9443"}
	s.Nodes = append(s.Nodes, source, target)
	s.Sources = append(s.Sources,
		&corev1alpha1.DataSource{Id: "db1", Name: "Source", Host: "source", Port: 3306, NodeId: source.Id, Username: "sync"},
		&corev1alpha1.DataSource{Id: "db2", Name: "Target", Host: "target", Port: 3306, NodeId: target.Id, Username: "sync"},
	)
	s.Mappings = append(s.Mappings, &corev1alpha1.Mapping{Id: "mapping", Name: "Mapping", ColumnMode: "INCLUDE",
		SourceTable: &corev1alpha1.TableConfig{Schema: "src", Name: "row"},
		TargetTable: &corev1alpha1.TableConfig{Schema: "dst", Name: "row"},
	})
	channel := &corev1alpha1.Channel{Id: "channel", Name: "Channel", Status: "STOP", SyncMode: "FIELD", SyncConsistency: "BASE"}
	s.Channels = append(s.Channels, channel)
	pipeline := &corev1alpha1.Pipeline{Id: "pipeline", Name: "Pipeline", ChannelId: channel.Id, SourceId: "db1", TargetId: "db2",
		SelectNodes: []string{source.Id}, ExtractNodes: []string{source.Id}, LoadNodes: []string{target.Id}, MappingIds: []string{"mapping"},
		Parameters: &corev1alpha1.PipelineParameters{SelectorMode: "BINLOG", ServerId: 50, BatchSize: 100, Parallelism: 4, PollIntervalMs: 100, ConflictPolicy: "UPSERT"},
	}
	s.Pipelines = append(s.Pipelines, pipeline)
	m := Manager{state: statemodel.State{Snapshot: s,
		NodeSecrets:     map[string]string{source.Id: testNodeSecret, target.Id: testNodeSecret},
		PipelineSecrets: map[string]string{pipeline.Id: testNodeSecret},
	}}
	config, err := m.pipelineConfiguration(pipeline)
	if err != nil || config.GetTargetOrdered() {
		t.Fatalf("mixed pipeline did not get the legacy protocol: %v, %v", config, err)
	}
	m.archivePipelineConfiguration(config, s.Revision)
	target.System = capable
	config, err = m.pipelineConfiguration(pipeline)
	if err != nil || config.GetTargetOrdered() {
		t.Fatalf("capability report retroactively changed the archive: %v, %v", config, err)
	}
	setChannel := func(status string, want int) {
		t.Helper()
		response, changed := m.applyWrite(&runtimev1alpha1.Request{Resource: "channels/state", Method: http.MethodPost, Id: channel.Id, Body: []byte(`{"status":"` + status + `"}`)}, false)
		if response.Status != int32(want) || changed != (want == http.StatusCreated) {
			t.Fatalf("%s status: %v", status, response)
		}
	}
	ordered := func() bool {
		return m.configurationAt(pipeline.Id, m.state.Snapshot.Revision).GetConfig().GetTargetOrdered()
	}
	ack := func() {
		t.Helper()
		s := m.state.Snapshot
		for _, node := range s.Nodes {
			node.ConfigRevision = s.Revision
		}
	}
	setChannel("START", http.StatusCreated)
	if ordered() {
		t.Fatal("undrained upgrade was enabled")
	}
	setChannel("STOP", http.StatusCreated)
	ack()
	setChannel("START", http.StatusCreated)
	if !ordered() {
		t.Fatal("drained pipeline did not enable target ordering")
	}
	m.archivePipelineConfiguration(&runtimev1alpha1.PipelineConfig{Pipeline: &corev1alpha1.Pipeline{
		Id: "legacy-route", SelectNodes: []string{target.Id}, LoadNodes: []string{source.Id},
	}}, s.Revision)
	target.System = legacy
	if !ordered() {
		t.Fatal("a capability report changed an active pipeline")
	}
	legacyGrant := m.peerPrincipal(target.Id)
	if slices.Contains(legacyGrant.LoadPipelines, pipeline.Id) || !slices.Contains(legacyGrant.SelectPipelines, "legacy-route") {
		t.Fatalf("capability isolation changed the wrong assignments: %+v", legacyGrant)
	}
	setChannel("STOP", http.StatusCreated)
	if !ordered() {
		t.Fatal("stopping a pipeline changed its mode before drain")
	}
	setChannel("START", http.StatusConflict)
	target = m.state.Snapshot.Nodes[1]
	target.Status = "OFFLINE"
	setChannel("START", http.StatusCreated)
	if !ordered() {
		t.Fatal("disappearance of a capability was treated as acknowledgment of a downgrade")
	}
	setChannel("STOP", http.StatusCreated)
	target.Status = "ONLINE"
	ack()
	setChannel("START", http.StatusConflict)
	// An older Node cannot prove it drained the ordered configuration.
	s = m.state.Snapshot
	node := s.Nodes[1]
	envelope := &runtimev1alpha1.Envelope{NodeId: node.Id, PipelineId: pipeline.Id, Revision: s.Revision, At: metav1.Timestamp(time.Now())}
	receipt := &runtimev1alpha1.Ack{Id: "stopped", Revision: s.Revision, PipelineConfiguration: &runtimev1alpha1.PipelineConfigurationObservation{Phase: "APPLIED"}}
	if response, changed := m.recordPipelineConfiguration(envelope, receipt, node); response.Status != http.StatusOK || changed {
		t.Fatal("recorded a drain report from an incompatible node")
	}
	s.Statuses = append(s.Statuses, &telemetryv1alpha1.NodeStatus{
		NodeId: target.Id, PipelineId: pipeline.Id, Stage: configurationStage, Status: "BLOCKED", ConfigRevision: s.Revision,
	})
	setChannel("START", http.StatusConflict)
	s = m.state.Snapshot
	for _, node := range s.Nodes {
		node.System = capable
		envelope.NodeId = node.Id
		if response, changed := m.recordPipelineConfiguration(envelope, receipt, node); response.Status != http.StatusOK || !changed {
			t.Fatal("stopped configuration receipt was not accepted")
		}
	}
	s.Nodes[1].System = legacy
	setChannel("START", http.StatusCreated)
	if ordered() {
		t.Fatal("drained mixed-version pipeline did not fall back")
	}
}
