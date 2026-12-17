package manager

import (
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"xdts.io/mysql/internal/manager/consistency"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// dropConsistencyWork removes what the Manager found by the checks for which gone is true, and the commands that
// their cycles wait for, which are in the outbox and would stay there with no cycle to answer them to.
func (m *Manager) dropConsistencyWork(s *runtimev1alpha1.Snapshot, gone func(checkID, pipelineID string) bool) {
	for _, state := range s.ConsistencyStates {
		if state.Cycle != nil && gone(state.Id, state.PipelineId) {
			m.dropVerifyCommand(state.Cycle.CommandId)
		}
	}
	dropConsistencyRecords(s, gone)
}

// applyConsistencyEdit settles what a check that is edited has in its state. A check that covers other tables, or
// judges them otherwise, ends the cycle that is running, which was made with the rules that it had, and holds no
// baseline: the revision that its records were found under is the one that there is not. A check whose interval
// changed has its next cycle that long after its last, so that a week is not waited for when it is an hour now.
func (m *Manager) applyConsistencyEdit(old *runtimev1alpha1.Snapshot, after *corev1alpha1.ConsistencyCheck, now time.Time) {
	index := slices.IndexFunc(m.state.Snapshot.ConsistencyStates, func(state *telemetryv1alpha1.ConsistencyState) bool { return state.Id == after.Id })
	before := slices.IndexFunc(old.ConsistencyChecks, func(check *corev1alpha1.ConsistencyCheck) bool { return check.Id == after.Id })
	if index < 0 || before < 0 {
		return
	}
	state, previous := m.state.Snapshot.ConsistencyStates[index], old.ConsistencyChecks[before]
	repairChanged := previous.AutoRepair != after.AutoRepair || previous.RepairDelete != after.RepairDelete || previous.RepairLimit != after.RepairLimit || previous.Enabled != after.Enabled
	if repairChanged && state.Cycle != nil && state.Cycle.Kind == consistency.Repair {
		m.endConsistencyCycle(index, after, consistency.Ending{Status: consistency.Incomplete, Message: "repair settings changed while its cycle ran"}, now)
		state = m.state.Snapshot.ConsistencyStates[index]
	}
	if repairChanged {
		state.NextRepairAt = nil
		if after.Enabled && after.AutoRepair && state.ConfigRevision != 0 && len(m.consistencyRepairOptions(after, state, false, now).AutoTables(state)) > 0 {
			state.NextRepairAt = timestamppb.New(now.Add(time.Duration(after.RecheckSeconds) * time.Second))
		}
	}
	if consistencyScopeChanged(previous, after) {
		if state.Cycle != nil {
			m.endConsistencyCycle(index, after, consistency.Ending{Status: consistency.Incomplete, Message: "the check was edited while its cycle ran"}, now)
			state = m.state.Snapshot.ConsistencyStates[index]
		}
		state.ConfigRevision = 0
		state.NextRepairAt = nil
	}
	if previous.IntervalSeconds != after.IntervalSeconds && state.Cycle == nil && state.LastCycleAt != nil {
		state.NextCycleAt = timestamppb.New(state.LastCycleAt.AsTime().Add(time.Duration(after.IntervalSeconds) * time.Second))
	}
}

// dropConsistencyRecords removes what the Manager found by the checks for which gone is true: the state of a
// check, which says what it knows now, and the records of its cycles. Only the Manager writes them, so a check that
// is deleted takes them with it, and nothing is left of a check that no longer is.
func dropConsistencyRecords(s *runtimev1alpha1.Snapshot, gone func(checkID, pipelineID string) bool) {
	s.ConsistencyStates = slices.DeleteFunc(s.ConsistencyStates, func(state *telemetryv1alpha1.ConsistencyState) bool {
		return gone(state.Id, state.PipelineId)
	})
	s.ConsistencyResults = slices.DeleteFunc(s.ConsistencyResults, func(result *telemetryv1alpha1.ConsistencyResult) bool {
		return gone(result.CheckId, result.PipelineId)
	})
}

// checkConsistencyCheck puts a check that a write made in the form that it is kept in, and holds it to the rules
// for consistency checks. old is the snapshot before the write and s the snapshot with it: the check is one of
// those of s, so that its name is compared with the names of the others of its pipeline.
//
// What a check found belongs to the pipeline that it was found in, so a check cannot be moved to another
// pipeline: what it knew of the first is not what it would know of the second.
func checkConsistencyCheck(old, s *runtimev1alpha1.Snapshot, check *corev1alpha1.ConsistencyCheck) error {
	consistency.Normalize(check)
	for _, before := range old.ConsistencyChecks {
		if before.Id == check.Id && before.PipelineId != check.PipelineId {
			return errors.New("consistency check pipeline cannot change; create a new check")
		}
	}
	return consistency.Validate(check, s.ConsistencyChecks, s.Pipelines)
}

// consistencyScopeChanged detects edits that invalidate previous comparison results.
func consistencyScopeChanged(before, after *corev1alpha1.ConsistencyCheck) bool {
	return !slices.Equal(before.Include, after.Include) || !slices.Equal(before.Exclude, after.Exclude) ||
		before.MaxRows != after.MaxRows || before.ConsistencyMode != after.ConsistencyMode
}
