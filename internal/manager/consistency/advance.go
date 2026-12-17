package consistency

import (
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// ScanTimeout, CompareTimeout, DetailTimeout and ClassifyTimeout are how long a stage has to answer, from the
	// time that its command is sent. A node refuses a command that is past its deadline, so a command that is left
	// in the outbox when the stage has been given up is never carried out.
	ScanTimeout     = 5 * time.Minute
	CompareTimeout  = 5 * time.Minute
	DetailTimeout   = 2 * time.Minute
	ClassifyTimeout = 2 * time.Minute
	// RepairTimeout is how long a key command of a repair has to be over, from the time that it is sent. It holds
	// the wait of a command for the channel to hand over the source, which is longer than a stage takes.
	RepairTimeout = 10 * time.Minute

	// SliceUnits and SliceBytes bound a slice of tables, which is what one scan asks for: the tables, and the bytes
	// of the digests of them, so that what one command carries stays small however many tables a check covers.
	SliceUnits = 100
	SliceBytes = 192 << 10
	// SampleLimit is how many keys of each kind a classification names for a table.
	SampleLimit = 10

	// MaxCycleProblems is how many tables a cycle keeps a record of while it runs. A cycle that finds more keeps
	// the worst, and counts all of them.
	MaxCycleProblems = 1000
	// MaxKeyBytes is how many bytes of key values the record of a table, and the record of a cycle, name.
	MaxKeyBytes = 16 << 10
)

// Timeout returns the response deadline interval for a verification stage.
func Timeout(stage string) time.Duration {
	switch stage {
	case runtimev1alpha1.VerifyScan:
		return ScanTimeout
	case runtimev1alpha1.VerifyCompare:
		return CompareTimeout
	case runtimev1alpha1.VerifyDetailSource:
		return DetailTimeout
	case StageRepair:
		return RepairTimeout
	}
	return ClassifyTimeout
}

// OnSelectNode reports whether the node that selects does the stage: the stages that read the source are its, and
// so is the key command of a repair, which copies rows from the source. The others are done by the node that loads.
func OnSelectNode(stage string) bool {
	return stage == runtimev1alpha1.VerifyScan || stage == runtimev1alpha1.VerifyDetailSource || stage == StageRepair
}

// Begin starts a cycle of the check and returns it with the request of its first stage. tables are the target
// tables, as schema.table, that a RECHECK covers; a recheck of no tables, or of more tables than a scan can name,
// is a FULL cycle, which covers them as well. revision is the revision of the configuration of the pipeline that
// the cycle is made under.
func Begin(check *corev1alpha1.ConsistencyCheck, kind string, tables []string, revision uint64, manual bool, now time.Time) (*telemetryv1alpha1.ConsistencyCycle, *runtimev1alpha1.VerifyRequest) {
	if kind != Recheck || len(tables) == 0 || len(tables) > runtimev1alpha1.MaxVerifyPatterns {
		kind, tables = Full, nil
	}
	cycle := &telemetryv1alpha1.ConsistencyCycle{
		Kind: kind, Manual: manual, StartedAt: timestamppb.New(now), Stage: runtimev1alpha1.VerifyScan,
		Revision: revision, Counts: &telemetryv1alpha1.ConsistencyCounts{}, Tables: slices.Clone(tables),
	}
	return cycle, scanRequest(check, cycle, now)
}

// scanRequest asks for the slice of tables that follows the ones that the cycle has covered. A repair takes one table
// at a time, because the rows that it is to correct are named for the table that is being corrected.
func scanRequest(check *corev1alpha1.ConsistencyCheck, cycle *telemetryv1alpha1.ConsistencyCycle, now time.Time) *runtimev1alpha1.VerifyRequest {
	include, units := slices.Clone(check.Include), uint32(SliceUnits)
	if cycle.Kind == Recheck || cycle.Kind == Repair {
		include = slices.Clone(cycle.Tables)
	}
	if cycle.Kind == Repair {
		units = 1
	}
	return &runtimev1alpha1.VerifyRequest{
		Stage: runtimev1alpha1.VerifyScan, Deadline: timestamppb.New(now.Add(Timeout(runtimev1alpha1.VerifyScan))), Include: include, Exclude: slices.Clone(check.Exclude),
		Cursor: cycle.Cursor, MaxRows: uint64(check.MaxRows), MaxUnits: units, MaxBytes: SliceBytes,
	}
}

// Refresh gives a request that is asked again, because the node was busy, a deadline of its own stage from now.
func Refresh(request *runtimev1alpha1.VerifyRequest, now time.Time) *runtimev1alpha1.VerifyRequest {
	again := proto.Clone(request).(*runtimev1alpha1.VerifyRequest)
	again.Deadline = timestamppb.New(now.Add(Timeout(again.Stage)))
	return again
}

// Advance incorporates a validated stage result and returns the next request. Comparison
// determines table status. Detail stages enrich that result without changing it. The cursor
// advances only after the whole slice completes. A nil request with stage REPAIR delegates
// pending key commands to Repaired.
func Advance(cycle *telemetryv1alpha1.ConsistencyCycle, check *corev1alpha1.ConsistencyCheck, previous map[string]*telemetryv1alpha1.ConsistencyProblem, asked *runtimev1alpha1.VerifyRequest, answer *runtimev1alpha1.VerifyResult, now time.Time) *runtimev1alpha1.VerifyRequest {
	switch asked.Stage {
	case runtimev1alpha1.VerifyScan:
		return afterScan(cycle, check, previous, answer, now)
	case runtimev1alpha1.VerifyCompare:
		return afterCompare(cycle, check, previous, asked, answer, now)
	case runtimev1alpha1.VerifyDetailSource:
		return afterDetail(cycle, check, asked, answer, now)
	case runtimev1alpha1.VerifyClassify:
		afterClassify(cycle, check, asked, answer, now)
		if NextRepairCommand(cycle) != nil {
			cycle.Stage = StageRepair
			return nil
		}
		return nextSlice(cycle, check, now)
	}
	cycle.Stage = ""
	return nil
}

func afterScan(cycle *telemetryv1alpha1.ConsistencyCycle, check *corev1alpha1.ConsistencyCheck, previous map[string]*telemetryv1alpha1.ConsistencyProblem, answer *runtimev1alpha1.VerifyResult, now time.Time) *runtimev1alpha1.VerifyRequest {
	cycle.SliceEnd = answer.Cursor
	var units []*runtimev1alpha1.VerifyUnit
	for _, unit := range answer.Units {
		if unit.Status != "" {
			// A table that the scan could not judge is settled: it has nothing to compare.
			settle(cycle, unit, previous, check, now)
			continue
		}
		units = append(units, compareUnit(unit))
	}
	if len(units) == 0 {
		return nextSlice(cycle, check, now)
	}
	cycle.Stage = runtimev1alpha1.VerifyCompare
	return &runtimev1alpha1.VerifyRequest{Stage: runtimev1alpha1.VerifyCompare, Deadline: timestamppb.New(now.Add(Timeout(runtimev1alpha1.VerifyCompare))), Units: units}
}

// compareUnit copies the source scan fields required for target comparison.
func compareUnit(scanned *runtimev1alpha1.VerifyUnit) *runtimev1alpha1.VerifyUnit {
	return &runtimev1alpha1.VerifyUnit{
		Schema: scanned.Schema, Table: scanned.Table, SourceTables: slices.Clone(scanned.SourceTables),
		SourceRows: scanned.SourceRows, Buckets: scanned.Buckets, Columns: slices.Clone(scanned.Columns), Families: slices.Clone(scanned.Families),
		KeyColumns: slices.Clone(scanned.KeyColumns), Digest: slices.Clone(scanned.Digest), Keyless: scanned.Keyless,
		Repairable: scanned.Repairable, RepairReason: scanned.RepairReason,
	}
}

func afterCompare(cycle *telemetryv1alpha1.ConsistencyCycle, check *corev1alpha1.ConsistencyCheck, previous map[string]*telemetryv1alpha1.ConsistencyProblem, asked *runtimev1alpha1.VerifyRequest, answer *runtimev1alpha1.VerifyResult, now time.Time) *runtimev1alpha1.VerifyRequest {
	answers := byKey(answer.Units)
	var details []*runtimev1alpha1.VerifyUnit
	for _, unit := range asked.Units {
		compared := proto.Clone(unit).(*runtimev1alpha1.VerifyUnit)
		if said := answers[Key(unit.Schema, unit.Table)]; said != nil {
			compared.Status, compared.Reason = said.Status, said.Reason
			compared.TargetRows, compared.Different, compared.Fingerprint = said.TargetRows, said.Different, said.Fingerprint
		} else {
			compared.Status, compared.Reason = Failed, "the node gave no answer for the table"
		}
		// A repair corrects the tables whose difference was confirmed, and leaves a table whose difference is not
		// the one that it was seen to have to be confirmed again before it is touched.
		if status := settle(cycle, compared, previous, check, now); status == Different || status == Pending && cycle.Kind != Repair {
			details = append(details, detailUnit(compared))
		}
	}
	if len(details) == 0 {
		return nextSlice(cycle, check, now)
	}
	cycle.Stage = runtimev1alpha1.VerifyDetailSource
	return &runtimev1alpha1.VerifyRequest{Stage: runtimev1alpha1.VerifyDetailSource, Deadline: timestamppb.New(now.Add(Timeout(runtimev1alpha1.VerifyDetailSource))), Units: details}
}

// detailUnit requests source rows for a bounded set of differing buckets.
func detailUnit(compared *runtimev1alpha1.VerifyUnit) *runtimev1alpha1.VerifyUnit {
	unit := compareUnit(compared)
	unit.Digest = nil
	unit.Different = slices.Clone(compared.Different)
	if len(unit.Different) > runtimev1alpha1.MaxVerifyDifferentBuckets {
		unit.Different, unit.Partial = unit.Different[:runtimev1alpha1.MaxVerifyDifferentBuckets], true
	}
	return unit
}

func afterDetail(cycle *telemetryv1alpha1.ConsistencyCycle, check *corev1alpha1.ConsistencyCheck, asked *runtimev1alpha1.VerifyRequest, answer *runtimev1alpha1.VerifyResult, now time.Time) *runtimev1alpha1.VerifyRequest {
	answers := byKey(answer.Units)
	var units []*runtimev1alpha1.VerifyUnit
	for _, unit := range asked.Units {
		said := answers[Key(unit.Schema, unit.Table)]
		switch {
		case said == nil || said.Status != "":
			explain(cycle, unit, "the rows of the source could not be listed", said)
		case len(said.Different) == 0:
			explain(cycle, unit, "the rows that differ are too many to be listed", nil)
		default:
			// Only the buckets whose rows were listed are looked at in the target: a bucket without its source rows
			// would show every row that the target holds in it as one that only the target has.
			classified := detailUnit(unit)
			classified.Different, classified.Lines = slices.Clone(said.Different), said.Lines
			classified.Partial = unit.Partial || said.Partial || len(said.Different) < len(unit.Different)
			units = append(units, classified)
		}
	}
	if len(units) == 0 {
		return nextSlice(cycle, check, now)
	}
	cycle.Stage = runtimev1alpha1.VerifyClassify
	limit := uint32(SampleLimit)
	if cycle.Kind == Repair {
		// The rows that a repair corrects are the ones that the classification names, as many as it may correct of a table.
		limit = uint32(min(repairLimit(check), runtimev1alpha1.MaxVerifyRepairKeys))
	}
	return &runtimev1alpha1.VerifyRequest{Stage: runtimev1alpha1.VerifyClassify, Deadline: timestamppb.New(now.Add(Timeout(runtimev1alpha1.VerifyClassify))), Units: units, SampleLimit: limit}
}

// afterClassify gives each table that differs the numbers and the keys that the classification found. A repair
// takes the commands that correct the rows from the keys that the answer names, which are more than a record keeps.
func afterClassify(cycle *telemetryv1alpha1.ConsistencyCycle, check *corev1alpha1.ConsistencyCheck, asked *runtimev1alpha1.VerifyRequest, answer *runtimev1alpha1.VerifyResult, now time.Time) {
	answers := byKey(answer.Units)
	for _, unit := range asked.Units {
		said := answers[Key(unit.Schema, unit.Table)]
		if said == nil || said.Status != "" {
			explain(cycle, unit, "the rows of the target could not be classified", said)
			continue
		}
		problem := problemOf(cycle, unit)
		if problem == nil {
			continue
		}
		problem.SourceOnly, problem.TargetOnly, problem.Changed = said.SourceOnly, said.TargetOnly, said.Changed
		budget := MaxKeyBytes
		problem.SourceOnlyKeys = keysOf(said.SourceOnlyKeys[:min(len(said.SourceOnlyKeys), SampleLimit)], &budget)
		problem.TargetOnlyKeys = keysOf(said.TargetOnlyKeys[:min(len(said.TargetOnlyKeys), SampleLimit)], &budget)
		problem.ChangedKeys = keysOf(said.ChangedKeys[:min(len(said.ChangedKeys), SampleLimit)], &budget)
		// The numbers are a lower bound when more buckets differ than were looked at, as the table was asked for, and
		// when the stage found more rows than it holds, as it says.
		problem.Partial = unit.Partial || said.Partial
		if cycle.Kind == Repair {
			planRepair(cycle, check, unit, said, problem, now)
		}
	}
}

// nextSlice asks for the slice after the one that was just covered, or ends the cycle when it was the last.
func nextSlice(cycle *telemetryv1alpha1.ConsistencyCycle, check *corev1alpha1.ConsistencyCheck, now time.Time) *runtimev1alpha1.VerifyRequest {
	if cycle.SliceEnd == "" {
		cycle.Stage = ""
		return nil
	}
	cycle.Cursor, cycle.SliceEnd = cycle.SliceEnd, ""
	cycle.Stage = runtimev1alpha1.VerifyScan
	return scanRequest(check, cycle, now)
}

// settle judges a table, counts it, and keeps what is known of it if it is not one that matches. It returns the state.
func settle(cycle *telemetryv1alpha1.ConsistencyCycle, unit *runtimev1alpha1.VerifyUnit, previous map[string]*telemetryv1alpha1.ConsistencyProblem, check *corev1alpha1.ConsistencyCheck, now time.Time) string {
	status, problem := Judge(unit, previous[Key(unit.Schema, unit.Table)], time.Duration(check.RecheckSeconds)*time.Second, now)
	Count(cycle.Counts, status, 1)
	if problem != nil {
		cycle.Problems = append(cycle.Problems, problem)
		if len(cycle.Problems) > MaxCycleProblems {
			cycle.Problems, _ = Cap(cycle.Problems, MaxCycleProblems)
		}
	}
	return status
}

// explain says in the record of a table that a stage that was to tell more of it could not, and why. The table
// keeps the state that it was given when it was compared.
func explain(cycle *telemetryv1alpha1.ConsistencyCycle, unit *runtimev1alpha1.VerifyUnit, what string, said *runtimev1alpha1.VerifyUnit) {
	problem := problemOf(cycle, unit)
	if problem == nil {
		return
	}
	problem.Partial = true
	problem.Reason = what
	if said != nil && said.Reason != "" {
		problem.Reason += ": " + said.Reason
	}
	problem.Reason = clip(problem.Reason, MaxReasonBytes)
}

// problemOf is the record that the cycle keeps of the table, or nil.
func problemOf(cycle *telemetryv1alpha1.ConsistencyCycle, unit *runtimev1alpha1.VerifyUnit) *telemetryv1alpha1.ConsistencyProblem {
	return problemNamed(cycle, unit.Schema, unit.Table)
}

// problemNamed is the record that the cycle keeps of the table with the name, or nil.
func problemNamed(cycle *telemetryv1alpha1.ConsistencyCycle, schema, table string) *telemetryv1alpha1.ConsistencyProblem {
	key := Key(schema, table)
	for _, problem := range cycle.Problems {
		if Key(problem.Schema, problem.Table) == key {
			return problem
		}
	}
	return nil
}

// byKey indexes the units of an answer by the name of their table.
func byKey(units []*runtimev1alpha1.VerifyUnit) map[string]*runtimev1alpha1.VerifyUnit {
	indexed := make(map[string]*runtimev1alpha1.VerifyUnit, len(units))
	for _, unit := range units {
		indexed[Key(unit.Schema, unit.Table)] = unit
	}
	return indexed
}

// keysOf turns the keys of an answer into those that a record keeps, as many of them as the budget of bytes of key
// values that is left allows, which it takes the bytes of them from.
func keysOf(keys []*runtimev1alpha1.KeyTuple, budget *int) []*telemetryv1alpha1.ConsistencyKey {
	var kept []*telemetryv1alpha1.ConsistencyKey
	for _, key := range keys {
		size := 0
		for _, value := range key.Values {
			size += len(value)
		}
		if size > *budget {
			break
		}
		*budget -= size
		kept = append(kept, &telemetryv1alpha1.ConsistencyKey{Values: slices.Clone(key.Values)})
	}
	return kept
}

// ProblemsByKey indexes the problems that a check knows of by the name of their table.
func ProblemsByKey(problems []*telemetryv1alpha1.ConsistencyProblem) map[string]*telemetryv1alpha1.ConsistencyProblem {
	indexed := make(map[string]*telemetryv1alpha1.ConsistencyProblem, len(problems))
	for _, problem := range problems {
		indexed[strings.ToLower(problem.Schema+"."+problem.Table)] = problem
	}
	return indexed
}
