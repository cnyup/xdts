package consistency

import (
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// MaxProblems is how many tables a check keeps a record of, and MaxTotalProblems how many all the checks of
	// the Manager keep. A check that has more says so, and keeps the worst.
	MaxProblems      = 100
	MaxTotalProblems = 1000
	// MaxSamples is how many rows the record of a cycle names in all.
	MaxSamples = 20
	// MaxResultsPerCheck and MaxResults are how many records of cycles the Manager keeps of a check, and of all of
	// them.
	MaxResultsPerCheck = 20
	MaxResults         = 2000
)

// Ending says how a cycle ended.
type Ending struct {
	// Complete says that the cycle judged every table that it was to cover. A cycle that did not says in Status
	// what became of it: FAILED when something that it needed did not work, which is also what it is taken to be
	// when it says nothing, and INCOMPLETE when it was stopped.
	Complete bool
	Status   string
	// Message says what went wrong when a cycle did not complete, and is kept for a cycle that did, if it has
	// something to say.
	Message string
	// ResultID is the identity of the record of the cycle, and the two nodes are those that did its stages.
	ResultID                 string
	SelectNodeID, LoadNodeID string
}

// Finish merges a cycle into a copy of the previous check state. Partial cycles preserve
// results outside their coverage. Full cycles recompute counts. Repairs skip unsent commands
// and schedule corrected tables for rechecking.
func (end Ending) Finish(state *telemetryv1alpha1.ConsistencyState, check *corev1alpha1.ConsistencyCheck, cycle *telemetryv1alpha1.ConsistencyCycle, now time.Time) (*telemetryv1alpha1.ConsistencyState, *telemetryv1alpha1.ConsistencyResult) {
	if cycle.Kind == Repair {
		skipUnsent(cycle, end.Message, now)
	}
	next := &telemetryv1alpha1.ConsistencyState{}
	if state != nil {
		next = proto.Clone(state).(*telemetryv1alpha1.ConsistencyState)
	}
	next.Id, next.PipelineId = check.Id, check.PipelineId
	if next.Counts == nil {
		next.Counts = &telemetryv1alpha1.ConsistencyCounts{}
	}
	cycleCounts := &telemetryv1alpha1.ConsistencyCounts{}
	if cycle.Counts != nil {
		cycleCounts = proto.Clone(cycle.Counts).(*telemetryv1alpha1.ConsistencyCounts)
	}
	started := cycle.StartedAt.AsTime()
	status := end.Status
	if status == "" {
		status = Failed
	}
	whole := end.Complete && cycle.Kind == Full

	// What the check knew of its tables is put in one of three places: the tables that the cycle found something of
	// are given what it found, the tables that it looked at and found nothing of are not problems now, or are not
	// there any more, and the others it did not look at, and keep what they had.
	found := ProblemsByKey(cycle.Problems)
	looked := func(problem *telemetryv1alpha1.ConsistencyProblem) bool {
		name := problem.Schema + "." + problem.Table
		if (cycle.Kind == Recheck || cycle.Kind == Repair) && !slices.ContainsFunc(cycle.Tables, func(table string) bool { return strings.EqualFold(table, name) }) {
			return false
		}
		return end.Complete || name <= cycle.Cursor
	}
	var kept, replaced, resolved []*telemetryv1alpha1.ConsistencyProblem
	for _, problem := range next.Problems {
		switch {
		case found[Key(problem.Schema, problem.Table)] != nil:
			replaced = append(replaced, problem)
		case looked(problem):
			resolved = append(resolved, problem)
		default:
			kept = append(kept, problem)
		}
	}
	counts := proto.Clone(cycleCounts).(*telemetryv1alpha1.ConsistencyCounts)
	if !whole {
		counts = proto.Clone(next.Counts).(*telemetryv1alpha1.ConsistencyCounts)
		before := ProblemsByKey(next.Problems)
		for _, problem := range replaced {
			Count(counts, problem.Status, -1)
		}
		for _, problem := range resolved {
			Count(counts, problem.Status, -1)
			counts.Matched++
		}
		for _, problem := range cycle.Problems {
			Count(counts, problem.Status, 1)
			if before[Key(problem.Schema, problem.Table)] == nil {
				counts.Matched--
			}
		}
		for _, count := range []*int64{&counts.Matched, &counts.Pending, &counts.Different, &counts.Repairing, &counts.Incomplete, &counts.Unsupported, &counts.Failed} {
			*count = max(0, *count)
		}
	}
	next.Counts = counts

	var truncated bool
	next.Problems, truncated = Cap(append(kept, cycle.Problems...), MaxProblems)
	next.Truncated = truncated || state != nil && state.Truncated && !whole
	// What a repair is not to do by itself is said in the record of the table, for a person to see why it is left.
	// Whether the pipeline takes in rows that are already at the target is not known here, and is taken to be so.
	options := RepairOptions{DeleteExtra: check.RepairDelete, Upsert: true}
	if check.AutoRepair {
		for _, problem := range next.Problems {
			if problem.Status != Different || problem.Reason != "" {
				continue
			}
			if reason := options.repairRefusal(problem, true); reason != "" {
				problem.Reason = clip("not corrected automatically: "+reason, MaxReasonBytes)
			}
		}
	}
	repairCommands, repairKeys := repairSent(cycle)
	if cycle.Kind == Repair && !cycle.Manual {
		window, sent := next.RepairWindowAt, next.RepairSent
		if window == nil || started.Before(window.AsTime()) || started.Sub(window.AsTime()) >= RepairWindow {
			window, sent = timestamppb.New(started), 0
		}
		next.RepairWindowAt, next.RepairSent = window, sent+repairCommands
	}

	next.Status = Worst(counts)
	if !end.Complete {
		next.Status = Worse(next.Status, status)
	}
	next.Message = end.Message
	next.ConfigRevision = cycle.Revision
	next.LastCycleAt = timestamppb.New(started)
	next.LastCycleMs = max(0, now.Sub(started).Milliseconds())
	if cycle.Kind == Full {
		next.NextCycleAt = timestamppb.New(started.Add(time.Duration(check.IntervalSeconds) * time.Second))
	}
	next.NextRecheckAt = nil
	wait := time.Duration(check.RecheckSeconds) * time.Second
	for _, problem := range next.Problems {
		var due time.Time
		switch {
		case problem.Status == Pending && problem.FirstSeenAt != nil:
			due = problem.FirstSeenAt.AsTime().Add(wait)
		case problem.Status == Repairing && problem.LastRepairAt != nil:
			due = problem.LastRepairAt.AsTime().Add(wait)
		default:
			continue
		}
		if !end.Complete && due.Before(now.Add(wait)) {
			// A cycle that did not end well does not bring the next one forward: it waits as a recheck does.
			due = now.Add(wait)
		}
		if next.NextRecheckAt == nil || due.Before(next.NextRecheckAt.AsTime()) {
			next.NextRecheckAt = timestamppb.New(due)
		}
	}
	next.NextRepairAt = nil
	if check.AutoRepair && len(options.AutoTables(next)) > 0 {
		at := now
		if cycle.Kind == Repair {
			// What a repair left that can still be corrected is not taken up again at once.
			at = now.Add(wait)
		}
		if next.RepairSent >= AutoRepairHourly && next.RepairWindowAt != nil {
			if reset := next.RepairWindowAt.AsTime().Add(RepairWindow); reset.After(at) {
				at = reset
			}
		}
		next.NextRepairAt = timestamppb.New(at)
	}
	switch {
	case next.Status == Different || next.Status == Failed:
		next.BadStreak++
	case next.Status == Repairing:
		// Tables that were corrected and wait to be compared again are not known to match, and are not known not to:
		// the streak is what it was.
	case next.Status == Pending && slices.ContainsFunc(next.Problems, func(problem *telemetryv1alpha1.ConsistencyProblem) bool {
		return problem.Status == Pending && problem.RepairAttempts > 0
	}):
		// A table that was corrected and differs again is not a difference that is seen for the first time.
		next.BadStreak++
	default:
		next.BadStreak = 0
	}
	next.Cycle = nil

	cycleStatus := Worst(cycleCounts)
	if !end.Complete {
		cycleStatus = Worse(cycleStatus, status)
	}
	result := &telemetryv1alpha1.ConsistencyResult{
		Id: end.ResultID, CheckId: check.Id, PipelineId: check.PipelineId, Kind: cycle.Kind, Manual: cycle.Manual, Status: cycleStatus,
		StartedAt: timestamppb.New(started), FinishedAt: timestamppb.New(now), DurationMs: next.LastCycleMs,
		Counts: cycleCounts, SelectNodeId: end.SelectNodeID, LoadNodeId: end.LoadNodeID,
		Message: end.Message, Samples: samples(cycle.Problems), RepairCommands: repairCommands, RepairKeys: repairKeys,
	}
	return next, result
}

// repairSent counts commands and keys sent, excluding skipped commands.
func repairSent(cycle *telemetryv1alpha1.ConsistencyCycle) (commands, keys int64) {
	for _, command := range cycle.GetRepair().GetCommands() {
		if command.Status == CommandSucceeded || command.Status == CommandFailed {
			commands++
			keys += command.KeyCount
		}
	}
	return commands, keys
}

// samples names rows of the tables that differ, the worst tables first, one row of each kind of a table before the
// second of any, until the record has as many as it holds, or as many bytes of key values as a record names.
func samples(problems []*telemetryv1alpha1.ConsistencyProblem) []*telemetryv1alpha1.ConsistencySample {
	ordered := slices.Clone(problems)
	slices.SortStableFunc(ordered, func(a, b *telemetryv1alpha1.ConsistencyProblem) int { return Rank(a.Status) - Rank(b.Status) })
	var named []*telemetryv1alpha1.ConsistencySample
	budget := MaxKeyBytes
	for depth := 0; ; depth++ {
		added := false
		for _, problem := range ordered {
			for _, kind := range []struct {
				name string
				keys []*telemetryv1alpha1.ConsistencyKey
			}{{SourceOnly, problem.SourceOnlyKeys}, {TargetOnly, problem.TargetOnlyKeys}, {Changed, problem.ChangedKeys}} {
				if depth >= len(kind.keys) || len(named) >= MaxSamples {
					continue
				}
				size := 0
				for _, value := range kind.keys[depth].Values {
					size += len(value)
				}
				if size > budget {
					return named
				}
				budget -= size
				named = append(named, &telemetryv1alpha1.ConsistencySample{Schema: problem.Schema, Table: problem.Table, Kind: kind.name, Key: proto.Clone(kind.keys[depth]).(*telemetryv1alpha1.ConsistencyKey)})
				added = true
			}
		}
		if !added {
			break
		}
	}
	return named
}

// Cap keeps the worst limit problems, in the order of their severity and then of their names, and says whether it
// left any out.
func Cap(problems []*telemetryv1alpha1.ConsistencyProblem, limit int) ([]*telemetryv1alpha1.ConsistencyProblem, bool) {
	ordered := slices.Clone(problems)
	slices.SortStableFunc(ordered, func(a, b *telemetryv1alpha1.ConsistencyProblem) int {
		if byRank := Rank(a.Status) - Rank(b.Status); byRank != 0 {
			return byRank
		}
		return strings.Compare(Key(a.Schema, a.Table), Key(b.Schema, b.Table))
	})
	if len(ordered) <= limit {
		return ordered, false
	}
	return ordered[:limit], true
}

// Limit takes problems from the states, until all of them keep no more than total, by dropping the least severe
// problem of the state that has the most, and marks the states that it took from as truncated. The problems of a
// state are in the order that Cap gives, the worst first. A state that has none is left as it is.
func Limit(states []*telemetryv1alpha1.ConsistencyState, total int) {
	count := 0
	for _, state := range states {
		count += len(state.Problems)
	}
	for ; count > total; count-- {
		var fullest *telemetryv1alpha1.ConsistencyState
		for _, state := range states {
			if fullest == nil || len(state.Problems) > len(fullest.Problems) {
				fullest = state
			}
		}
		fullest.Problems = fullest.Problems[:len(fullest.Problems)-1]
		fullest.Truncated = true
	}
}

// Retain keeps the latest records of cycles: at most perCheck of each check, and at most total of all. The records
// are in the order in which they were made, the oldest first, and so are those that are kept.
func Retain(results []*telemetryv1alpha1.ConsistencyResult, perCheck, total int) []*telemetryv1alpha1.ConsistencyResult {
	seen := make(map[string]int)
	var kept []*telemetryv1alpha1.ConsistencyResult
	for i := len(results) - 1; i >= 0 && len(kept) < total; i-- {
		if seen[results[i].CheckId] < perCheck {
			seen[results[i].CheckId]++
			kept = append(kept, results[i])
		}
	}
	slices.Reverse(kept)
	return kept
}
