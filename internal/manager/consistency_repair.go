package manager

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"xdts.io/mysql/internal/manager/consistency"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// consistencyRepairOptions captures the write permissions of this repair, not mutable pipeline references.
func (m *Manager) consistencyRepairOptions(check *corev1alpha1.ConsistencyCheck, state *telemetryv1alpha1.ConsistencyState, manual bool, now time.Time) consistency.RepairOptions {
	options := consistency.RepairOptions{DeleteExtra: check.RepairDelete, Commands: consistency.RepairAllowance(state, now)}
	if pipeline := m.pipelineOf(check.PipelineId); pipeline != nil {
		options.Upsert = pipeline.GetParameters().GetConflictPolicy() == "UPSERT"
	}
	if manual {
		options.Commands = consistency.ManualRepairCommands
		options.DeleteExtra = false
	}
	return options
}

// consistencyRepairReady checks both ends of the pipeline before scheduling a repair.
func (m *Manager) consistencyRepairReady(pipeline *corev1alpha1.Pipeline, revision uint64, now time.Time) error {
	for _, stage := range []string{runtimev1alpha1.VerifyScan, runtimev1alpha1.VerifyClassify} {
		if _, err := m.verifyNode(pipeline, stage, revision, nil, now, true); err != nil {
			return err
		}
	}
	return nil
}

// continueConsistencyCycle handles the distinction between a completed read and a planned write.
func (m *Manager) continueConsistencyCycle(index int, check *corev1alpha1.ConsistencyCheck, pipeline *corev1alpha1.Pipeline, next *runtimev1alpha1.VerifyRequest, now time.Time) {
	state := m.state.Snapshot.ConsistencyStates[index]
	for next == nil && state.Cycle.Stage == consistency.StageRepair {
		if err := m.issueConsistencyRepair(state, pipeline, now); err == nil {
			return
		} else {
			next = consistency.Repaired(state.Cycle, check, consistency.CommandFailed, cleanNodeText(err.Error()), now)
		}
	}
	if next == nil {
		m.endConsistencyCycle(index, check, consistency.Ending{Complete: true}, now)
		return
	}
	if err := m.issueStage(state, pipeline, next, time.Time{}, now); err != nil {
		m.endConsistencyCycle(index, check, consistency.Ending{Status: consistency.Failed, Message: fmt.Sprintf("the %s stage could not be asked: %s", next.Stage, cleanNodeText(err.Error()))}, now)
	}
}

// issueConsistencyRepair queues a single ordinary, durable key command under the cycle's configuration fence.
func (m *Manager) issueConsistencyRepair(state *telemetryv1alpha1.ConsistencyState, pipeline *corev1alpha1.Pipeline, now time.Time) error {
	cycle := state.Cycle
	planned := consistency.NextRepairCommand(cycle)
	if planned == nil {
		return errors.New("the repair stage has no planned command")
	}
	revision, err := m.ensureKeyCommandReady(pipeline, planned.Action)
	if err != nil {
		return err
	}
	if revision != cycle.Revision {
		return errors.New("the configuration of the pipeline changed")
	}
	if err := m.consistencyRepairReady(pipeline, revision, now); err != nil {
		return err
	}
	var requiredCapabilities []string
	if planned.Action == consistency.DeleteKeys {
		requiredCapabilities = []string{runtimev1alpha1.CapabilityVerifyRepairDelete}
	}
	nodeID, err := m.verifyNode(pipeline, consistency.StageRepair, revision, nil, now, true, requiredCapabilities...)
	if err != nil {
		if planned.Action == consistency.DeleteKeys && errors.Is(err, errVerifyNodeUnsupported) {
			return errors.New("the Select node must support guarded consistency deletion")
		}
		return err
	}
	active := 0
	for _, command := range m.state.Snapshot.Commands {
		if isActiveCommand(command.Status) {
			active++
		}
	}
	if active >= maxPendingCommands {
		return errors.New("too many pending commands")
	}
	command := &runtimev1alpha1.Command{PipelineId: pipeline.Id, Action: planned.Action, Schema: planned.SourceSchema, Table: planned.SourceTable, KeyColumns: slices.Clone(planned.KeyColumns)}
	for _, key := range planned.Keys {
		if consistency.KeyMayBeTruncated(key.Values) {
			return errors.New("the stored repair key may be truncated; repeat the consistency check before repair")
		}
		command.Keys = append(command.Keys, &runtimev1alpha1.KeyTuple{Values: slices.Clone(key.Values)})
	}
	if err := command.ValidateKeyArguments(); err != nil {
		return err
	}
	if err := m.queueCommand(command, nodeID, "", revision); err != nil {
		return err
	}
	cycle.CommandId, cycle.NodeId = command.Id, nodeID
	cycle.Deadline = timestamppb.New(now.Add(consistency.RepairTimeout))
	return nil
}

// pollConsistencyRepair consumes a terminal command only once. A timeout ends the cycle but does not pretend
// to cancel a node's durable work: its active command and outbox retain the pipeline fence until it acknowledges.
func (m *Manager) pollConsistencyRepair(index int, check *corev1alpha1.ConsistencyCheck, pipeline *corev1alpha1.Pipeline, now time.Time) bool {
	state := m.state.Snapshot.ConsistencyStates[index]
	cycle := state.Cycle
	for _, command := range m.state.Snapshot.Commands {
		if command.Id != cycle.CommandId || command.NodeId != cycle.NodeId || command.PipelineId != pipeline.Id || !isKeyAction(command.Action) {
			continue
		}
		if isActiveCommand(command.Status) {
			if cycle.Deadline != nil && !now.Before(cycle.Deadline.AsTime()) {
				m.endConsistencyCycle(index, check, consistency.Ending{Status: consistency.Failed, Message: "repair command timed out; wait for its acknowledgment before retrying"}, now)
				return true
			}
			return false
		}
		next := consistency.Repaired(cycle, check, command.Status, cleanNodeText(command.Message), now)
		cycle.CommandId = ""
		m.continueConsistencyCycle(index, check, pipeline, next, now)
		return true
	}
	m.endConsistencyCycle(index, check, consistency.Ending{Status: consistency.Failed, Message: "the repair command is no longer recorded"}, now)
	return true
}
