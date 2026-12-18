package manager

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/timestamppb"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/consistency"
	statemodel "xdts.io/mysql/internal/manager/state"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// Retry a busy stage at a fixed interval before failing its cycle.
	consistencyBusyRetries = 30
	consistencyBusyDelay   = 5 * time.Second
	// consistencyTextLimit bounds the stored failure reason in bytes.
	consistencyTextLimit = 512
)

// errVerifyNodeTaken signals that another check occupies all eligible nodes.
var errVerifyNodeTaken = errors.New("the nodes that can do the stage are busy with another consistency check")

// errVerifyNodeUnsupported indicates that no eligible node advertises the required capability.
var errVerifyNodeUnsupported = errors.New("the node does not support consistency checks")

// queueVerify saves a stage command in the outbox and returns its ID.
// The owning cycle tracks it separately from user commands and audit records.
// Delivery begins at notBefore and stops when the cycle stops waiting for the ID.
func (m *Manager) queueVerify(request *runtimev1alpha1.VerifyRequest, nodeID, pipelineID string, revision uint64, notBefore time.Time) (string, error) {
	command := &runtimev1alpha1.Command{
		Id: metav1.NewID(), NodeId: nodeID, PipelineId: pipelineID, Action: "verify", Status: "PENDING",
		At: metav1.Timestamp(time.Now().UTC()), Verify: request,
	}
	if err := command.ValidateVerify(); err != nil {
		return "", fmt.Errorf("verify command is not valid: %w", err)
	}
	envelope, err := runtimev1alpha1.NewEnvelope(runtimev1alpha1.KindCommand, nodeID, pipelineID, revision, command)
	if err != nil {
		return "", errors.New("verify command encoding failed")
	}
	body, err := envelope.Encode(m.state.NodeSecrets[nodeID])
	if err != nil {
		return "", errors.New("verify command signing failed")
	}
	m.state.Outbox = append(m.state.Outbox, statemodel.OutboundMessage{
		ID: command.Id, Route: iproto.NodeRoute(nodeID, runtimev1alpha1.KindCommand), Body: body, NodeID: nodeID,
		Revision: envelope.Revision, Kind: runtimev1alpha1.KindCommand, DispatchUntil: notBefore,
	})
	return command.Id, nil
}

// dropVerifyCommand takes the command out of the outbox: the cycle that waited for it has its answer, or has ended.
func (m *Manager) dropVerifyCommand(id string) {
	if slices.ContainsFunc(m.state.Snapshot.Commands, func(command *runtimev1alpha1.Command) bool {
		return command.Id == id && isKeyAction(command.Action) && isActiveCommand(command.Status)
	}) {
		return
	}
	m.state.Outbox = slices.DeleteFunc(m.state.Outbox, func(pending statemodel.OutboundMessage) bool {
		return pending.ID == id && pending.Kind == runtimev1alpha1.KindCommand
	})
}

// verifyRequestOf is the request that the command in the outbox carries, or nil when there is no such command.
func (m *Manager) verifyRequestOf(id string) *runtimev1alpha1.VerifyRequest {
	for _, pending := range m.state.Outbox {
		if pending.ID != id || pending.Kind != runtimev1alpha1.KindCommand {
			continue
		}
		envelope, err := runtimev1alpha1.DecodeEnvelope(pending.Body)
		command := &runtimev1alpha1.Command{}
		if err != nil || envelope.DecodePayload(command) != nil || !runtimev1alpha1.VerifyAction(command.Action) {
			return nil
		}
		return command.Verify
	}
	return nil
}

// validVerifyPublication checks that the active cycle still expects this command on the node
// assigned to its stage.
func (m *Manager) validVerifyPublication(command *runtimev1alpha1.Command) bool {
	if command.Verify == nil || command.PipelineId == "" {
		return false
	}
	for _, state := range m.state.Snapshot.ConsistencyStates {
		cycle := state.Cycle
		if cycle == nil || cycle.CommandId != command.Id || cycle.NodeId != command.NodeId || state.PipelineId != command.PipelineId {
			continue
		}
		for _, pipeline := range m.state.Snapshot.Pipelines {
			if pipeline.Id != command.PipelineId {
				continue
			}
			return slices.Contains(verifyNodes(pipeline, command.Verify.Stage), command.NodeId)
		}
	}
	return false
}

// verifyNode selects an available node with the required revision and capabilities.
// The scheduler retries busy nodes separately from unsupported stages.
func (m *Manager) verifyNode(pipeline *corev1alpha1.Pipeline, stage string, revision uint64, taken map[string]bool, now time.Time, repair bool, extraCapabilities ...string) (string, error) {
	var busy, unsupported bool
	for _, id := range verifyNodes(pipeline, stage) {
		index := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == id })
		if index < 0 || !m.nodeFitsVerify(m.state.Snapshot.Nodes[index], pipeline.Id, revision, now) {
			continue
		}
		capabilities := m.state.Snapshot.Nodes[index].GetSystem().GetCapabilities()
		switch {
		case !slices.Contains(capabilities, runtimev1alpha1.CapabilityVerify):
			unsupported = true
		case repair && !slices.Contains(capabilities, runtimev1alpha1.CapabilityVerifyRepair):
			unsupported = true
		case slices.ContainsFunc(extraCapabilities, func(required string) bool { return !slices.Contains(capabilities, required) }):
			unsupported = true
		case taken[id]:
			busy = true
		default:
			return id, nil
		}
	}
	switch {
	case busy:
		return "", errVerifyNodeTaken
	case unsupported:
		return "", errVerifyNodeUnsupported
	}
	return "", fmt.Errorf("no node of the pipeline that %s is enabled and online with the current configuration", verifyRole(stage))
}

// nodeFitsVerify checks availability, heartbeat freshness and the applied revision.
func (m *Manager) nodeFitsVerify(node *corev1alpha1.Node, pipelineID string, revision uint64, now time.Time) bool {
	seen := metav1.Time(node.LastSeen)
	applied, _ := m.pipelineConfigurationApplied(node, pipelineID, revision)
	return node.Enabled && node.Status == "ONLINE" && !seen.After(now.Add(time.Minute)) && now.Sub(seen) <= m.config.HeartbeatTimeoutDuration() && applied
}

// issueStage queues the next stage and records the expected node, command ID and deadline.
func (m *Manager) issueStage(state *telemetryv1alpha1.ConsistencyState, pipeline *corev1alpha1.Pipeline, request *runtimev1alpha1.VerifyRequest, notBefore, now time.Time) error {
	cycle := state.Cycle
	nodeID, err := m.verifyNode(pipeline, request.Stage, cycle.Revision, nil, now, cycle.Kind == consistency.Repair)
	if err != nil {
		return err
	}
	id, err := m.queueVerify(request, nodeID, pipeline.Id, cycle.Revision, notBefore)
	if err != nil {
		return err
	}
	cycle.Stage, cycle.CommandId, cycle.NodeId, cycle.Deadline = request.Stage, id, nodeID, timestamppb.New(request.Deadline.AsTime())
	if consistency.OnSelectNode(request.Stage) {
		cycle.SelectNodeId = nodeID
	} else {
		cycle.LoadNodeId = nodeID
	}
	return nil
}

// routeVerifyAck delivers a stage result to the waiting cycle. Duplicate or late results are
// acknowledged without changing state. Failures without a result use the ordinary command
// path.
func (m *Manager) routeVerifyAck(envelope *runtimev1alpha1.Envelope, ack *runtimev1alpha1.Ack, now time.Time) (bool, bool) {
	for i, state := range m.state.Snapshot.ConsistencyStates {
		if cycle := state.Cycle; cycle != nil && cycle.Stage != consistency.StageRepair && cycle.CommandId == ack.Id && cycle.NodeId == envelope.NodeId {
			m.answerStage(i, ack, now)
			return true, true
		}
	}
	return ack.Verify != nil, false
}

// answerStage applies the expected stage result to the indexed check cycle.
func (m *Manager) answerStage(index int, ack *runtimev1alpha1.Ack, now time.Time) {
	s := m.state.Snapshot
	state := s.ConsistencyStates[index]
	cycle := state.Cycle
	check, pipeline := m.consistencyCheckOf(state.Id), m.pipelineOf(state.PipelineId)
	asked := m.verifyRequestOf(cycle.CommandId)
	switch {
	case check == nil || pipeline == nil:
		m.dropConsistencyState(index)
		return
	case asked == nil:
		m.endConsistencyCycle(index, check, consistency.Ending{Status: consistency.Failed, Message: "the command of the stage is no longer queued"}, now)
		return
	case !ack.Success && ack.Message == runtimev1alpha1.VerifyBusy:
		m.askAgain(index, check, pipeline, asked, now)
		return
	case !ack.Success || ack.Verify == nil:
		m.endConsistencyCycle(index, check, consistency.Ending{Status: consistency.Failed, Message: fmt.Sprintf("node %s could not do the %s stage: %s", cycle.NodeId, cycle.Stage, cleanNodeText(ack.Message))}, now)
		return
	}
	if err := ack.Verify.Validate(asked); err != nil {
		m.endConsistencyCycle(index, check, consistency.Ending{Status: consistency.Failed, Message: fmt.Sprintf("the answer of node %s for the %s stage was not right: %s", cycle.NodeId, cycle.Stage, cleanNodeText(err.Error()))}, now)
		return
	}
	next := consistency.Advance(cycle, check, consistency.Baselines(state, cycle.Revision), asked, ack.Verify, now)
	m.dropVerifyCommand(cycle.CommandId)
	cycle.Busy = 0
	cycle.CommandId = ""
	m.continueConsistencyCycle(index, check, pipeline, next, now)
}

// askAgain asks a stage that a node was too busy for again, a few seconds later, with a deadline of its own, and
// gives the stage up when it has been asked too many times.
func (m *Manager) askAgain(index int, check *corev1alpha1.ConsistencyCheck, pipeline *corev1alpha1.Pipeline, asked *runtimev1alpha1.VerifyRequest, now time.Time) {
	state := m.state.Snapshot.ConsistencyStates[index]
	cycle := state.Cycle
	if cycle.Busy >= consistencyBusyRetries {
		m.endConsistencyCycle(index, check, consistency.Ending{Status: consistency.Failed, Message: fmt.Sprintf("node %s stayed busy with another stage for the %s stage", cycle.NodeId, cycle.Stage)}, now)
		return
	}
	busy := cycle.Busy + 1
	m.dropVerifyCommand(cycle.CommandId)
	if err := m.issueStage(state, pipeline, consistency.Refresh(asked, now), now.Add(consistencyBusyDelay), now); err != nil {
		m.endConsistencyCycle(index, check, consistency.Ending{Status: consistency.Failed, Message: fmt.Sprintf("the %s stage could not be asked again: %s", cycle.Stage, cleanNodeText(err.Error()))}, now)
		return
	}
	cycle.Busy = busy
}

// endConsistencyCycle ends the cycle of the state at the index: the command that it waits for is taken out of the
// outbox, the state has what the cycle found, and a record of the cycle is kept, as many as are kept of a check and of
// all of them.
func (m *Manager) endConsistencyCycle(index int, check *corev1alpha1.ConsistencyCheck, end consistency.Ending, now time.Time) {
	s := m.state.Snapshot
	state := s.ConsistencyStates[index]
	cycle := state.Cycle
	if !end.Complete && cycle.Stage == consistency.StageRepair && consistency.NextRepairCommand(cycle) != nil {
		for _, command := range s.Commands {
			if command.Id != cycle.CommandId || command.NodeId != cycle.NodeId || command.PipelineId != state.PipelineId || !isKeyAction(command.Action) {
				continue
			}
			status, message := command.Status, cleanNodeText(command.Message)
			if isActiveCommand(status) {
				status, message = consistency.CommandFailed, end.Message+"; durable command may still be running"
			}
			// Account for work already issued even when its cycle is interrupted. Only work that was never
			// issued is SKIPPED; dropping the cycle must not refund the automatic command quota.
			consistency.Repaired(cycle, check, status, message, now)
			break
		}
	}
	m.dropVerifyCommand(cycle.CommandId)
	end.ResultID, end.SelectNodeID, end.LoadNodeID = metav1.NewID(), cycle.SelectNodeId, cycle.LoadNodeId
	next, result := end.Finish(state, check, cycle, now)
	s.ConsistencyStates[index] = next
	s.ConsistencyResults = consistency.Retain(append(s.ConsistencyResults, result), consistency.MaxResultsPerCheck, consistency.MaxResults)
	consistency.Limit(s.ConsistencyStates, consistency.MaxTotalProblems)
	attributes := []any{
		slog.String("check_id", check.Id), slog.String("pipeline_id", check.PipelineId), slog.String("kind", result.Kind), slog.String("status", result.Status),
		slog.Bool("complete", end.Complete), slog.Int64("duration_ms", result.DurationMs), slog.Bool("manual", result.Manual),
	}
	if !end.Complete {
		slog.Warn("consistency cycle ended early", append(attributes, slog.String("reason", end.Message))...)
		return
	}
	slog.Info("consistency cycle finished", attributes...)
}

// dropConsistencyState takes the state of a check that is not there any more, with the command that it waited for.
func (m *Manager) dropConsistencyState(index int) {
	s := m.state.Snapshot
	if cycle := s.ConsistencyStates[index].Cycle; cycle != nil {
		m.dropVerifyCommand(cycle.CommandId)
	}
	s.ConsistencyStates = slices.Delete(s.ConsistencyStates, index, index+1)
}

// consistencyCheckOf is the check with the identity, or nil.
func (m *Manager) consistencyCheckOf(id string) *corev1alpha1.ConsistencyCheck {
	for _, check := range m.state.Snapshot.ConsistencyChecks {
		if check.Id == id {
			return check
		}
	}
	return nil
}

// pipelineOf is the pipeline with the identity, or nil.
func (m *Manager) pipelineOf(id string) *corev1alpha1.Pipeline {
	for _, pipeline := range m.state.Snapshot.Pipelines {
		if pipeline.Id == id {
			return pipeline
		}
	}
	return nil
}

// cleanNodeText limits stored diagnostics to one line and truncates on a UTF-8 boundary.
func cleanNodeText(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(text, ""))
	if len(text) <= consistencyTextLimit {
		return text
	}
	cut := consistencyTextLimit
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut]
}

// verifyNodes are the nodes of the pipeline that may do the stage.
func verifyNodes(pipeline *corev1alpha1.Pipeline, stage string) []string {
	if consistency.OnSelectNode(stage) {
		return pipeline.SelectNodes
	}
	return pipeline.LoadNodes
}

// verifyRole names the pipeline role required for a verification stage.
func verifyRole(stage string) string {
	if consistency.OnSelectNode(stage) {
		return "selects"
	}
	return "loads"
}
