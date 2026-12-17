package manager

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/consistency"
	"xdts.io/mysql/internal/manager/resources"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// handleConsistencyRepair revalidates confirmed differences before sending any writes. Deletion is opt-in
// for each manual invocation, independently of the automatic repair setting of the check.
func (m *Manager) handleConsistencyRepair(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	if req.Method != http.MethodPost {
		return resources.Failure(http.StatusMethodNotAllowed, "method not allowed"), false
	}
	if req.Id == "" {
		return resources.Failure(http.StatusNotFound, "resource not found"), false
	}
	var input struct {
		Tables      []string `json:"tables"`
		DeleteExtra bool     `json:"delete_extra"`
	}
	body := bytes.TrimSpace(req.Body)
	if len(body) > 0 {
		var fields map[string]json.RawMessage
		if body[0] != '{' || resources.DecodeStrict(body, &fields) != nil {
			return resources.Failure(http.StatusBadRequest, "repair body must be a JSON object"), false
		}
		for name, value := range fields {
			if (name != "tables" && name != "delete_extra") || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				return resources.Failure(http.StatusBadRequest, "invalid repair request fields"), false
			}
		}
		if err := resources.DecodeStrict(body, &input); err != nil {
			return resources.Failure(http.StatusBadRequest, err.Error()), false
		}
	}
	if len(input.Tables) > consistency.MaxRepairTables {
		return resources.Failure(http.StatusBadRequest, "too many repair tables"), false
	}
	for _, name := range input.Tables {
		schema, table, ok := strings.Cut(name, ".")
		if !ok || !metav1.ValidIdentifier(schema) || !metav1.ValidIdentifier(table) {
			return resources.Failure(http.StatusBadRequest, "repair tables must be explicit schema.table identifiers"), false
		}
	}
	check := m.consistencyCheckOf(req.Id)
	if check == nil {
		return resources.Failure(http.StatusNotFound, "consistency check not found"), false
	}
	pipeline := m.pipelineOf(check.PipelineId)
	if pipeline == nil {
		return resources.Failure(http.StatusNotFound, "pipeline not found"), false
	}
	state := m.consistencyState(check.Id)
	if state != nil && state.Cycle != nil {
		return resources.Failure(http.StatusConflict, "a cycle of the consistency check is already running"), false
	}
	load := m.consistencyLoad()
	if load.pipelines[pipeline.Id] || load.total >= consistencyCycles {
		return resources.Failure(http.StatusConflict, "another consistency check is running or the cycle limit is reached"), false
	}
	now := time.Now().UTC()
	revision, _, err := m.consistencyBegin(pipeline, false, load.nodes, now)
	if err != nil {
		return resources.Failure(http.StatusConflict, conflictReason(err)), false
	}
	if _, err := m.ensureSyncReady(pipeline, "consistency repair", false, m.channelStarted(pipeline)); err != nil {
		return resources.Failure(http.StatusConflict, conflictReason(err)), false
	}
	if err := m.consistencyRepairReady(pipeline, revision, now); err != nil {
		return resources.Failure(http.StatusConflict, conflictReason(err)), false
	}
	nodeID, err := m.verifyNode(pipeline, runtimev1alpha1.VerifyScan, revision, load.nodes, now, true)
	if err != nil {
		return resources.Failure(http.StatusConflict, conflictReason(err)), false
	}
	if state == nil || len(consistency.Baselines(state, revision)) == 0 {
		return resources.Failure(http.StatusConflict, "run the check and confirm differences under the current configuration before repairing"), false
	}
	options := m.consistencyRepairOptions(check, state, true, now)
	options.DeleteExtra = input.DeleteExtra
	tables, err := options.ManualTables(state, input.Tables)
	if err != nil {
		return resources.Failure(http.StatusConflict, cleanNodeText(err.Error())), false
	}
	cycle, request := options.BeginRepair(check, tables, revision, true, now)
	if cycle == nil {
		return resources.Failure(http.StatusConflict, "no repair tables or too many tables; select a smaller subset"), false
	}
	if err := m.queueConsistencyCycle(state, check, cycle, request, nodeID, revision); err != nil {
		return resources.Failure(http.StatusInternalServerError, err.Error()), false
	}
	audited := iproto.CloneMessage(req)
	audited.Resource = "consistency-checks"
	m.addManagementAudit(audited, "repair-consistency-check")
	return resources.Success(http.StatusAccepted, &apiv1alpha1.OperationResult{Ok: true}), true
}
