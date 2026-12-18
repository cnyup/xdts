package manager

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"xdts.io/mysql/internal/engine/database"
	core "xdts.io/mysql/proto/core/v1alpha1"
	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestAtomicReceiptDatasourceEdit(t *testing.T) {
	m := boundedFullSyncManager(t)
	target := m.state.Snapshot.Sources[1].DeepCopy()
	target.Properties = map[string]string{database.AtomicReceiptSchemaProperty: "xdts_meta"}
	edit := func(source *core.DataSource) (*runtime.Response, bool) {
		t.Helper()
		body, err := json.Marshal(source)
		if err != nil {
			t.Fatal(err)
		}
		return m.handleWriteRequest(&runtime.Request{Resource: "sources", Method: http.MethodPut, Id: source.Id, Body: body})
	}
	if response, changed := edit(target); changed || response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "must support atomic load receipts") {
		t.Fatalf("unsupported datasource owner accepted: %v", response)
	}
	m.state.Snapshot.Nodes[1].System = &core.SystemInfo{Cpus: 1, Capabilities: []string{runtime.CapabilityAtomicLoadReceipt}}
	if response, changed := edit(target); changed || response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "must support atomic load receipts") {
		t.Fatalf("datasource changed while a peer node is unsupported: %v", response)
	}
	m.state.Snapshot.Nodes[0].System = m.state.Snapshot.Nodes[1].System.DeepCopy()
	if response, changed := edit(target); changed || response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "stop affected channel") {
		t.Fatalf("datasource changed while its channel was paused: %v", response)
	}
	m.state.Snapshot.Channels[0].Status = "STOP"
	m.state.Configurations[0].Config.Channel.Status = "STOP"
	if response, changed := edit(target); !changed || response.Status != http.StatusOK {
		t.Fatalf("capable datasource owner rejected: %v", response)
	}
	target.Properties[database.AtomicReceiptGCProperty] = "true"
	if response, changed := edit(target); changed || response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "must support atomic receipt collection") {
		t.Fatalf("receipt collection accepted on legacy nodes: %v", response)
	}
	m.state.Snapshot.Nodes[1].System.Capabilities = append(m.state.Snapshot.Nodes[1].System.Capabilities, runtime.CapabilityAtomicReceiptGC)
	if response, changed := edit(target); changed || response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "must support atomic receipt collection") {
		t.Fatalf("receipt collection accepted with a legacy peer: %v", response)
	}
	m.state.Snapshot.Nodes[0].System = m.state.Snapshot.Nodes[1].System.DeepCopy()
	if response, changed := edit(target); changed || response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "acknowledge stopped configuration") {
		t.Fatalf("receipt collection accepted before the latest configuration drained: %v", response)
	}
	for _, node := range m.state.Snapshot.Nodes {
		node.ConfigRevision = m.state.Snapshot.Revision
	}
	if response, changed := edit(target); !changed || response.Status != http.StatusOK {
		t.Fatalf("collection-capable datasource owner rejected: %v", response)
	}
	target.Properties[database.AtomicCommandReceiptGCProperty] = "true"
	if response, changed := edit(target); changed || response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "must support command receipt collection") {
		t.Fatalf("command receipt collection accepted by incremental-only nodes: %v", response)
	}
	for _, node := range m.state.Snapshot.Nodes {
		node.ConfigRevision = m.state.Snapshot.Revision
		node.System.Capabilities = append(node.System.Capabilities, runtime.CapabilityAtomicCommandReceiptGC)
	}
	if response, changed := edit(target); !changed || response.Status != http.StatusOK {
		t.Fatalf("command receipt collection rejected by capable nodes: %v", response)
	}
	peer := m.state.Snapshot.Nodes[0]
	peer.System = nil
	if err := m.bindPipelineSources(m.state.Snapshot.Pipelines[0].DeepCopy(), nil); err == nil || !strings.Contains(err.Error(), "must support atomic load receipts") {
		t.Fatalf("atomic target bound to unsupported peer: %v", err)
	}
	m.state.Snapshot.Pipelines[0].CheckpointInitialized = true
	delete(target.Properties, database.AtomicReceiptSchemaProperty)
	delete(target.Properties, database.AtomicReceiptGCProperty)
	delete(target.Properties, database.AtomicCommandReceiptGCProperty)
	if response, changed := edit(target); changed || response.Status != http.StatusBadRequest || !strings.Contains(response.Error, "cannot change the atomic receipt schema") {
		t.Fatalf("initialized receipt schema was removed: %v", response)
	}
}
