package manager

import (
	"errors"
	"net/http"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/consistency"
	"xdts.io/mysql/internal/manager/resources"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// runConsistencyAuditAction is what the audit log records for a cycle that a person asked for. A cycle that begins by
// itself is not recorded: it begins as often as the check says, and would fill the log.
const runConsistencyAuditAction = "run-consistency-check"

// handleConsistencyRun begins a cycle of a check at the request of a person. The cycle covers every table, whether
// the check is enabled or not and whether the channel of the pipeline is started or not, and is refused, with the
// reason, when there is one running, when the pipeline is not ready to be checked, when the nodes that could do it
// cannot verify, and when as many cycles run as are allowed. The answer is that it was accepted: the cycle takes as
// long as it takes, and its outcome is in the state of the check.
func (m *Manager) handleConsistencyRun(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	if req.Method != http.MethodPost {
		return resources.Failure(http.StatusMethodNotAllowed, "method not allowed"), false
	}
	if req.Id == "" {
		return resources.Failure(http.StatusNotFound, "resource not found"), false
	}
	if err := resources.EmptyActionBody(req.Body); err != nil {
		return resources.Failure(http.StatusBadRequest, err.Error()), false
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
	switch {
	case load.pipelines[pipeline.Id]:
		return resources.Failure(http.StatusConflict, "another consistency check of the pipeline is running"), false
	case load.total >= consistencyCycles:
		return resources.Failure(http.StatusConflict, "as many consistency checks are running as are allowed at once"), false
	}
	now := time.Now().UTC()
	revision, nodeID, err := m.consistencyBegin(pipeline, false, load.nodes, now)
	if err != nil {
		return resources.Failure(http.StatusConflict, conflictReason(err)), false
	}
	if state == nil {
		state = &telemetryv1alpha1.ConsistencyState{Id: check.Id, PipelineId: check.PipelineId}
		m.state.Snapshot.ConsistencyStates = append(m.state.Snapshot.ConsistencyStates, state)
	}
	if err := m.beginConsistencyCycle(state, check, consistency.Full, revision, nodeID, true, now); err != nil {
		return resources.Failure(http.StatusInternalServerError, err.Error()), false
	}
	audited := iproto.CloneMessage(req)
	audited.Resource = "consistency-checks"
	m.addManagementAudit(audited, runConsistencyAuditAction)
	return resources.Success(http.StatusAccepted, &apiv1alpha1.OperationResult{Ok: true}), true
}

// conflictReason is what is said to a person of why a cycle cannot begin.
func conflictReason(err error) string {
	if errors.Is(err, errVerifyNodeTaken) {
		return "the node that does the first stage is busy with another consistency check"
	}
	return cleanNodeText(err.Error())
}
