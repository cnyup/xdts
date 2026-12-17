package consistency

import (
	"hash/fnv"
	"time"

	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// StaggerWindow bounds the initial delay for checks created together.
const StaggerWindow = time.Minute

// Stagger derives a stable initial delay from the check ID, capped by both the interval and
// StaggerWindow.
func Stagger(id string, interval time.Duration) time.Duration {
	window := min(interval, StaggerWindow)
	if window <= 0 {
		return 0
	}
	sum := fnv.New32a()
	_, _ = sum.Write([]byte(id))
	if wait := time.Duration(sum.Sum32()) * time.Millisecond % window; wait > 0 {
		return wait
	}
	return window
}

// Due chooses a FULL cycle first, then a RECHECK, then a REPAIR when their respective deadlines have passed.
// Reads take priority over writes so a due full scan or confirmation refreshes the evidence before repair.
// No cycle is due while another cycle is running.
func Due(state *telemetryv1alpha1.ConsistencyState, now time.Time) string {
	switch {
	case state == nil || state.Cycle != nil:
		return ""
	case state.NextCycleAt != nil && !now.Before(state.NextCycleAt.AsTime()):
		return Full
	case state.NextRecheckAt != nil && !now.Before(state.NextRecheckAt.AsTime()):
		return Recheck
	case state.NextRepairAt != nil && !now.Before(state.NextRepairAt.AsTime()):
		return Repair
	}
	return ""
}

// RecheckTables are the tables that a recheck covers, as schema.table: those that the check knows to be PENDING, and
// those that were corrected and wait to be compared again, in the order of its record.
func RecheckTables(state *telemetryv1alpha1.ConsistencyState) []string {
	var tables []string
	for _, problem := range state.GetProblems() {
		if problem.Status == Pending || problem.Status == Repairing {
			tables = append(tables, problem.Schema+"."+problem.Table)
		}
	}
	return tables
}

// Baselines returns prior problems only for the same nonzero configuration revision.
// Different mapping rules can change difference fingerprints.
func Baselines(state *telemetryv1alpha1.ConsistencyState, revision uint64) map[string]*telemetryv1alpha1.ConsistencyProblem {
	if state == nil || state.ConfigRevision != revision || revision == 0 {
		return nil
	}
	return ProblemsByKey(state.Problems)
}
