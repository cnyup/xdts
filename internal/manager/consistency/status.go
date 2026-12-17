package consistency

import (
	"strings"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// The states of a target table, and of a check as the worst of its tables. The last three are what a stage says of
// a table that it could not judge, and have the words of the protocol.
const (
	Match       = "MATCH"
	Pending     = "PENDING"
	Different   = "DIFFERENT"
	Repairing   = "REPAIRING"
	Incomplete  = runtimev1alpha1.VerifyIncomplete
	Unsupported = runtimev1alpha1.VerifyUnsupported
	Failed      = runtimev1alpha1.VerifyFailed
)

// The kinds of a cycle: FULL covers every table of the check, RECHECK the tables that are PENDING or REPAIRING, and
// REPAIR takes the keys of the rows that differ in the tables that it was asked to correct, and corrects them.
const (
	Full    = "FULL"
	Recheck = "RECHECK"
	Repair  = "REPAIR"
)

// StageRepair is the stage of a REPAIR cycle that sends a key command and waits for it to be over, after the stages
// that take the keys. It is not a stage of the protocol: a node is not asked for it.
const StageRepair = "REPAIR"

// The kinds of the rows that a cycle names as samples.
const (
	SourceOnly = "SOURCE_ONLY"
	TargetOnly = "TARGET_ONLY"
	Changed    = "CHANGED"
)

// bySeverity lists the states from the worst to the best. A table that was repaired and waits to be compared again is
// not worse than one that is not known to differ, and is worse than one whose difference is not confirmed.
var bySeverity = []string{Different, Failed, Repairing, Pending, Incomplete, Unsupported, Match}

// Rank is the place of a state in the order of severity, 0 being the worst. A word that is not a state ranks before
// all of them, so that nothing that is not known is shown as better than what is.
func Rank(status string) int {
	for rank, known := range bySeverity {
		if known == status {
			return rank
		}
	}
	return -1
}

// slot is the count of the tables that are in the state, or nil for a word that is not one.
func slot(counts *telemetryv1alpha1.ConsistencyCounts, status string) *int64 {
	switch status {
	case Match:
		return &counts.Matched
	case Pending:
		return &counts.Pending
	case Different:
		return &counts.Different
	case Repairing:
		return &counts.Repairing
	case Incomplete:
		return &counts.Incomplete
	case Unsupported:
		return &counts.Unsupported
	case Failed:
		return &counts.Failed
	}
	return nil
}

// Count adds n tables in the state to the counts. A word that is not a state is not counted.
func Count(counts *telemetryv1alpha1.ConsistencyCounts, status string, n int64) {
	if count := slot(counts, status); count != nil {
		*count += n
	}
}

// Worst is the state of a check whose tables are counted: the worst that any of them is in, or MATCH when every
// table matches, or when there is none.
func Worst(counts *telemetryv1alpha1.ConsistencyCounts) string {
	for _, status := range bySeverity[:len(bySeverity)-1] {
		if *slot(counts, status) > 0 {
			return status
		}
	}
	return Match
}

// Worse is the worse of two states.
func Worse(a, b string) string {
	if Rank(b) < Rank(a) {
		return b
	}
	return a
}

// Key is the name by which a check knows a target table: schema.table in lower case, as the stages tell the tables
// of one request apart.
func Key(schema, table string) string { return strings.ToLower(schema + "." + table) }
