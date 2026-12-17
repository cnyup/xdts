package consistency

import (
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/timestamppb"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// MaxReasonBytes is how much of what a stage says to explain a table is kept in the record of it.
	MaxReasonBytes = 1024
	// MaxRecordedSources is how many of the source tables of a target table its record names, the rest being only
	// counted.
	MaxRecordedSources = 20
)

// Judge compares bucket differences with the previous observation. New or changed differences
// stay PENDING until confirmed after the recheck interval. A matching table clears its record.
// A repaired table needs a fresh confirmation before another repair.
func Judge(unit *runtimev1alpha1.VerifyUnit, previous *telemetryv1alpha1.ConsistencyProblem, recheck time.Duration, now time.Time) (string, *telemetryv1alpha1.ConsistencyProblem) {
	problem := &telemetryv1alpha1.ConsistencyProblem{
		Schema: unit.Schema, Table: unit.Table,
		SourceTables: recordedSources(unit.SourceTables), SourceTableCount: uint32(len(unit.SourceTables)),
		SourceRows: unit.SourceRows, TargetRows: unit.TargetRows,
		Keyless: unit.Keyless, Repairable: unit.Repairable, RepairReason: clip(unit.RepairReason, MaxReasonBytes),
	}
	if previous != nil {
		problem.RepairAttempts, problem.LastRepairTotal = previous.RepairAttempts, previous.LastRepairTotal
		if previous.LastRepairAt != nil {
			problem.LastRepairAt = timestamppb.New(previous.LastRepairAt.AsTime())
		}
		if previous.Status == Repairing && unit.Status == "" && len(unit.Different) > 0 && unit.Fingerprint != previous.Fingerprint {
			problem.RepairAttempts = 0
		}
	}
	if unit.Status != "" {
		problem.Status, problem.Reason = unit.Status, clip(unit.Reason, MaxReasonBytes)
		return problem.Status, problem
	}
	if len(unit.Different) == 0 {
		return Match, nil
	}
	problem.Fingerprint = unit.Fingerprint
	problem.FirstSeenAt = timestamppb.New(now)
	problem.Status = Pending
	problem.Partial = len(unit.Different) > runtimev1alpha1.MaxVerifyDifferentBuckets
	if previous != nil && previous.FirstSeenAt != nil && previous.Fingerprint == unit.Fingerprint && (previous.Status == Pending || previous.Status == Different) {
		first := previous.FirstSeenAt.AsTime()
		if first.After(now) {
			first = now
		}
		problem.FirstSeenAt = timestamppb.New(first)
		if previous.Status == Different || !now.Before(first.Add(recheck)) {
			problem.Status = Different
		}
	}
	return problem.Status, problem
}

// recordedSources is the source tables that a record names: the first of them, when there are more than it holds.
func recordedSources(names []string) []string {
	return append([]string(nil), names[:min(len(names), MaxRecordedSources)]...)
}

// clip cuts text to at most limit bytes, not in the middle of a character.
func clip(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	prefix := text[:limit]
	for i, r := range prefix {
		if r == utf8.RuneError {
			if _, size := utf8.DecodeRuneInString(prefix[i:]); size == 1 {
				return prefix[:i]
			}
		}
	}
	return prefix
}
