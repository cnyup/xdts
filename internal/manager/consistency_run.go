package manager

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"xdts.io/mysql/internal/manager/consistency"
	statemodel "xdts.io/mysql/internal/manager/state"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// consistencyPassInterval is how often the cycles of the checks are looked after. The stages have minutes to
	// answer, so a few seconds are not missed, and what a pass costs is not paid every second: whether a pipeline is
	// ready to be checked is settled from a copy of the whole state.
	consistencyPassInterval = 5 * time.Second
	// consistencyRetryAfter is how long a check that was found not to be ready to begin a cycle is let alone.
	consistencyRetryAfter = 30 * time.Second
	// consistencyPassLooks is how many checks one pass looks at to begin their cycles, and consistencyCycles how
	// many cycles run at once in all. A pipeline has one at a time.
	consistencyPassLooks = 8
	consistencyCycles    = 4
)

// runConsistencyChecks looks after the cycles of the checks, once in consistencyPassInterval: it ends those that
// cannot go on, and begins those that are due. It keeps what it does in the state that the caller commits and reports
// whether it changed it. It belongs to the owner, like the state.
func (m *Manager) runConsistencyChecks(now time.Time) bool {
	s := m.state.Snapshot
	if len(s.ConsistencyChecks) == 0 && len(s.ConsistencyStates) == 0 {
		return false
	}
	if now.Sub(m.consistencyPassAt) < consistencyPassInterval {
		return false
	}
	m.consistencyPassAt = now
	changed := m.settleConsistencyCycles(now)
	return m.startConsistencyCycles(now) || changed
}

// settleConsistencyCycles ends the cycles that cannot go on: those that something took the pipeline for, whose
// configuration is not the one that they began with, whose command is not in the outbox any more, or whose stage was
// not answered in time. What is looked at first is what it is better to say of the cycle: a cycle that a full sync cut
// short was not one that failed.
func (m *Manager) settleConsistencyCycles(now time.Time) bool {
	s := m.state.Snapshot
	moved := m.consistencyRevision != s.Revision
	m.consistencyRevision = s.Revision
	changed := false
	for i := 0; i < len(s.ConsistencyStates); i++ {
		state := s.ConsistencyStates[i]
		if state.Cycle == nil {
			continue
		}
		check, pipeline := m.consistencyCheckOf(state.Id), m.pipelineOf(state.PipelineId)
		if check == nil || pipeline == nil {
			m.dropConsistencyState(i)
			i--
			changed = true
			continue
		}
		if end, stopped := m.consistencyStopped(state, pipeline, moved, now); stopped {
			m.endConsistencyCycle(i, check, end, now)
			changed = true
		} else if state.Cycle.Stage == consistency.StageRepair {
			changed = m.pollConsistencyRepair(i, check, pipeline, now) || changed
		}
	}
	return changed
}

// consistencyStopped determines whether an active cycle must end and why.
func (m *Manager) consistencyStopped(state *telemetryv1alpha1.ConsistencyState, pipeline *corev1alpha1.Pipeline, moved bool, now time.Time) (consistency.Ending, bool) {
	cycle := state.Cycle
	for _, command := range m.state.Snapshot.Commands {
		if command.PipelineId == pipeline.Id && isActiveCommand(command.Status) && holdsPipeline(command.Action) && !(cycle.Stage == consistency.StageRepair && command.Id == cycle.CommandId && command.NodeId == cycle.NodeId) {
			return consistency.Ending{Status: consistency.Incomplete, Message: "a full sync or key command took the pipeline"}, true
		}
	}
	switch {
	case moved && m.consistencyConfigurationMoved(pipeline, cycle.Revision):
		return consistency.Ending{Status: consistency.Incomplete, Message: "the configuration of the pipeline changed"}, true
	case cycle.Stage == consistency.StageRepair:
		return consistency.Ending{}, false
	case !slices.ContainsFunc(m.state.Outbox, func(pending statemodel.OutboundMessage) bool {
		return pending.ID == cycle.CommandId && pending.Kind == runtimev1alpha1.KindCommand
	}):
		return consistency.Ending{Status: consistency.Failed, Message: fmt.Sprintf("the command of the %s stage is no longer queued for node %s", cycle.Stage, cycle.NodeId)}, true
	case cycle.Deadline != nil && now.After(cycle.Deadline.AsTime()):
		return consistency.Ending{Status: consistency.Failed, Message: fmt.Sprintf("node %s did not answer the %s stage in time", cycle.NodeId, cycle.Stage)}, true
	}
	return consistency.Ending{}, false
}

// consistencyConfigurationMoved detects a pipeline revision change during a check.
func (m *Manager) consistencyConfigurationMoved(pipeline *corev1alpha1.Pipeline, revision uint64) bool {
	current, found := m.pipelineConfigurationRevision(pipeline)
	return !found || current != revision
}

// consistencyBegin says why a cycle of the check cannot begin now, as an error, or returns the revision of the
// configuration that it would be made under and the node that would do its first stage. scheduled is whether the
// check begins by itself, which it does only while the channel of the pipeline is started: a channel that is not has
// no replication, and what a check would find in it is what is expected. A person may ask for one all the same.
func (m *Manager) consistencyBegin(pipeline *corev1alpha1.Pipeline, scheduled bool, taken map[string]bool, now time.Time) (uint64, string, error) {
	if scheduled && !m.channelStarted(pipeline) {
		return 0, "", errors.New("the channel of the pipeline is not started")
	}
	revision, err := m.ensureSyncReady(pipeline, "consistency check", false, true)
	if err != nil {
		return 0, "", err
	}
	nodeID, err := m.verifyNode(pipeline, runtimev1alpha1.VerifyScan, revision, taken, now, false)
	if err != nil {
		return 0, "", err
	}
	return revision, nodeID, nil
}

// beginConsistencyCycle begins a cycle of the check, which waits for the node to answer its first stage. The state is
// the one of the check, which has no cycle.
func (m *Manager) beginConsistencyCycle(state *telemetryv1alpha1.ConsistencyState, check *corev1alpha1.ConsistencyCheck, kind string, revision uint64, nodeID string, manual bool, now time.Time) error {
	var tables []string
	if kind == consistency.Recheck {
		tables = consistency.RecheckTables(state)
	}
	cycle, request := consistency.Begin(check, kind, tables, revision, manual, now)
	if kind == consistency.Repair {
		if !check.AutoRepair || len(consistency.Baselines(state, revision)) == 0 {
			return errors.New("automatic repair requires confirmed differences under the current configuration")
		}
		options := m.consistencyRepairOptions(check, state, false, now)
		tables = options.AutoTables(state)
		cycle, request = options.BeginRepair(check, tables, revision, manual, now)
		if cycle == nil {
			return errors.New("no table or command allowance for automatic repair")
		}
	}
	return m.queueConsistencyCycle(state, check, cycle, request, nodeID, revision)
}

// queueConsistencyCycle persists the first request and its owning cycle together.
func (m *Manager) queueConsistencyCycle(state *telemetryv1alpha1.ConsistencyState, check *corev1alpha1.ConsistencyCheck, cycle *telemetryv1alpha1.ConsistencyCycle, request *runtimev1alpha1.VerifyRequest, nodeID string, revision uint64) error {
	id, err := m.queueVerify(request, nodeID, check.PipelineId, revision, time.Time{})
	if err != nil {
		return err
	}
	cycle.CommandId, cycle.NodeId, cycle.SelectNodeId, cycle.Deadline = id, nodeID, nodeID, timestamppb.New(request.Deadline.AsTime())
	state.Cycle, state.Message = cycle, ""
	slog.Info("consistency cycle started", slog.String("check_id", check.Id), slog.String("pipeline_id", check.PipelineId), slog.String("kind", cycle.Kind), slog.Bool("manual", cycle.Manual), slog.String("node_id", nodeID))
	return nil
}

// consistencyLoad tracks active checks, their pipelines and the nodes they are waiting on.
type consistencyLoad struct {
	total     int
	pipelines map[string]bool
	nodes     map[string]bool
}

func (m *Manager) consistencyLoad() consistencyLoad {
	load := consistencyLoad{pipelines: make(map[string]bool), nodes: make(map[string]bool)}
	for _, state := range m.state.Snapshot.ConsistencyStates {
		if cycle := state.Cycle; cycle != nil {
			load.total++
			load.pipelines[state.PipelineId] = true
			load.nodes[cycle.NodeId] = true
		}
	}
	return load
}

// consistencyState is the state of the check, or nil.
func (m *Manager) consistencyState(checkID string) *telemetryv1alpha1.ConsistencyState {
	for _, state := range m.state.Snapshot.ConsistencyStates {
		if state.Id == checkID {
			return state
		}
	}
	return nil
}

// startConsistencyCycles begins the cycles that are due. A check that is enabled and has never been looked at is given
// a state, and a time for its first cycle that is its own. Of the checks that are due the one that has waited the
// longest goes first. A check that cannot begin says why in its state, if it is not what it said already, and is not
// looked at again for a while.
func (m *Manager) startConsistencyCycles(now time.Time) bool {
	s := m.state.Snapshot
	changed := false
	for _, check := range s.ConsistencyChecks {
		if check.Enabled && m.consistencyState(check.Id) == nil {
			wait := consistency.Stagger(check.Id, time.Duration(check.IntervalSeconds)*time.Second)
			s.ConsistencyStates = append(s.ConsistencyStates, &telemetryv1alpha1.ConsistencyState{Id: check.Id, PipelineId: check.PipelineId, NextCycleAt: timestamppb.New(now.Add(wait))})
			changed = true
		}
	}
	for id, until := range m.consistencyRetry {
		if !until.After(now) || m.consistencyCheckOf(id) == nil {
			delete(m.consistencyRetry, id)
		}
	}
	type due struct {
		check *corev1alpha1.ConsistencyCheck
		state *telemetryv1alpha1.ConsistencyState
		kind  string
		at    time.Time
	}
	var queue []due
	for _, check := range s.ConsistencyChecks {
		state := m.consistencyState(check.Id)
		if state != nil && state.NextRepairAt != nil && (!check.AutoRepair || !check.Enabled) {
			state.NextRepairAt = nil
			changed = true
		}
		kind := consistency.Due(state, now)
		if !check.Enabled || kind == "" || m.consistencyRetry[check.Id].After(now) {
			continue
		}
		at := state.NextCycleAt
		if kind == consistency.Recheck {
			at = state.NextRecheckAt
		} else if kind == consistency.Repair {
			at = state.NextRepairAt
		}
		queue = append(queue, due{check, state, kind, at.AsTime()})
	}
	slices.SortStableFunc(queue, func(a, b due) int {
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return strings.Compare(a.check.Id, b.check.Id)
	})
	load := m.consistencyLoad()
	for looked, next := 0, 0; next < len(queue) && looked < consistencyPassLooks && load.total < consistencyCycles; next++ {
		item := queue[next]
		if load.pipelines[item.check.PipelineId] {
			continue
		}
		pipeline := m.pipelineOf(item.check.PipelineId)
		if pipeline == nil {
			continue
		}
		looked++
		revision, nodeID, err := m.consistencyBegin(pipeline, true, load.nodes, now)
		if err == nil && item.kind == consistency.Repair {
			err = m.consistencyRepairReady(pipeline, revision, now)
			if err == nil {
				nodeID, err = m.verifyNode(pipeline, runtimev1alpha1.VerifyScan, revision, load.nodes, now, true)
			}
		}
		if err == nil {
			err = m.beginConsistencyCycle(item.state, item.check, item.kind, revision, nodeID, false, now)
		}
		switch {
		case err == nil:
			load.total++
			load.pipelines[item.check.PipelineId], load.nodes[nodeID] = true, true
			changed = true
		case errors.Is(err, errVerifyNodeTaken):
		default:
			if m.consistencyRetry == nil {
				m.consistencyRetry = make(map[string]time.Time)
			}
			m.consistencyRetry[item.check.Id] = now.Add(consistencyRetryAfter)
			if message := cleanNodeText(err.Error()); item.state.Message != message {
				item.state.Message = message
				changed = true
			}
		}
	}
	return changed
}
