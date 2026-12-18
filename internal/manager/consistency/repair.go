package consistency

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/types/known/timestamppb"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// Repair commands either copy rows from the source or remove extra target rows.
const (
	SyncKeys   = "sync-keys"
	DeleteKeys = "delete-keys"
)

// Unsent repair commands are marked skipped when the cycle ends.
const (
	CommandSucceeded = "SUCCEEDED"
	CommandFailed    = "FAILED"
	CommandSkipped   = "SKIPPED"
)

const (
	// MaxRepairAttempts limits consecutive automatic repairs without progress.
	MaxRepairAttempts = 3
	// Automatic repairs are limited per cycle and per hour.
	AutoRepairCommands = 20
	AutoRepairHourly   = 60
	// ManualRepairCommands is how many key commands one repair that a person asks for sends at most.
	ManualRepairCommands = 50
	// RepairWindow is the time over which AutoRepairHourly is counted.
	RepairWindow = time.Hour
	// MaxRepairTables is how many tables one repair covers.
	MaxRepairTables = runtimev1alpha1.MaxVerifyPatterns
)

// RepairOptions restricts destructive operations and the number of commands per cycle.
type RepairOptions struct {
	// DeleteExtra allows removal of rows found only on the target.
	DeleteExtra bool
	// Upsert allows copying source rows over existing target rows.
	Upsert bool
	// Commands is the remaining command budget.
	Commands int64
}

// BeginRepair returns the cycle and its first request, or two nil values if no repair can run.
func (options RepairOptions) BeginRepair(check *corev1alpha1.ConsistencyCheck, tables []string, revision uint64, manual bool, now time.Time) (*telemetryv1alpha1.ConsistencyCycle, *runtimev1alpha1.VerifyRequest) {
	if len(tables) == 0 || len(tables) > MaxRepairTables || options.Commands < 1 {
		return nil, nil
	}
	cycle := &telemetryv1alpha1.ConsistencyCycle{
		Kind: Repair, Manual: manual, StartedAt: timestamppb.New(now), Stage: runtimev1alpha1.VerifyScan,
		Revision: revision, Counts: &telemetryv1alpha1.ConsistencyCounts{}, Tables: slices.Clone(tables),
		Repair: &telemetryv1alpha1.ConsistencyRepair{DeleteExtra: options.DeleteExtra, Upsert: options.Upsert, CommandsLeft: options.Commands},
	}
	return cycle, scanRequest(check, cycle, now)
}

// repairRefusal explains why a table cannot be repaired. Automatic repairs also enforce the retry limit.
func (options RepairOptions) repairRefusal(problem *telemetryv1alpha1.ConsistencyProblem, automatic bool) string {
	switch {
	case problem.Status != Different:
		return "the table is " + problem.Status + ", and only a table that is DIFFERENT is corrected"
	case !problem.Repairable:
		return notRepairable(problem.RepairReason)
	case automatic && problem.RepairAttempts >= MaxRepairAttempts:
		return gaveUp(problem.RepairAttempts)
	}
	// The numbers are those of the last time that the rows of the table were set against each other. A table whose rows
	// were not is not turned away for what is not known of it.
	copies, removals := problem.SourceOnly+problem.Changed > 0, problem.TargetOnly > 0
	var reasons []string
	if copies && !options.Upsert {
		reasons = append(reasons, noUpsert)
	}
	if removals && !options.DeleteExtra {
		reasons = append(reasons, noDelete)
	}
	if (copies || removals) && len(reasons) == boolCount(copies, removals) {
		return strings.Join(reasons, "; ")
	}
	return ""
}

const (
	noUpsert             = "the rows that the source has are not copied, as the pipeline does not take in rows that are already at the target (conflict policy UPSERT)"
	noDelete             = "the rows that only the target has are not deleted, as deleting them is not enabled"
	noVerifiedDeleteKeys = "deleting rows found only at the target requires verified numeric or temporal key columns"
)

// AutoTables selects eligible tables in check order, up to the per-cycle limit.
func (options RepairOptions) AutoTables(state *telemetryv1alpha1.ConsistencyState) []string {
	var tables []string
	for _, problem := range state.GetProblems() {
		if options.repairRefusal(problem, true) == "" {
			tables = append(tables, problem.Schema+"."+problem.Table)
		}
	}
	return tables[:min(len(tables), MaxRepairTables)]
}

// ManualTables validates every requested schema.table name before starting any repair.
// An empty selection includes all eligible tables.
func (options RepairOptions) ManualTables(state *telemetryv1alpha1.ConsistencyState, requested []string) ([]string, error) {
	if len(requested) > MaxRepairTables {
		return nil, fmt.Errorf("a repair covers at most %d tables", MaxRepairTables)
	}
	known := ProblemsByKey(state.GetProblems())
	wanted := make(map[string]bool, len(requested))
	for _, name := range requested {
		key := strings.ToLower(name)
		problem := known[key]
		if problem == nil {
			return nil, fmt.Errorf("table %s has no difference that the check knows of", name)
		}
		if reason := options.repairRefusal(problem, false); reason != "" {
			return nil, fmt.Errorf("table %s is not corrected: %s", name, reason)
		}
		wanted[key] = true
	}
	var tables []string
	for _, problem := range state.GetProblems() {
		if len(requested) > 0 && !wanted[Key(problem.Schema, problem.Table)] || options.repairRefusal(problem, false) != "" {
			continue
		}
		tables = append(tables, problem.Schema+"."+problem.Table)
	}
	if len(tables) == 0 {
		return nil, errors.New("the check has no table that is DIFFERENT and can be corrected")
	}
	return tables, nil
}

// repairLimit caps the validated per-table limit at the command budget.
func repairLimit(check *corev1alpha1.ConsistencyCheck) int64 {
	return min(check.RepairLimit, MaxRepairLimit)
}

func boolCount(values ...bool) int {
	count := 0
	for _, value := range values {
		if value {
			count++
		}
	}
	return count
}

func notRepairable(reason string) string {
	if reason == "" {
		return "the rows of the table cannot be corrected by their keys"
	}
	return "the rows of the table cannot be corrected by their keys: " + reason
}

func gaveUp(attempts uint32) string {
	return fmt.Sprintf("automatic repair gave up after %d attempts that did not bring the table nearer to matching", attempts)
}

// RepairAllowance is how many key commands a repair that a check begins by itself may send at now: those that one repair
// sends at most, and what is left of those that the repairs of the check send in an hour, counted from the first that was
// sent in the hour that is running.
func RepairAllowance(state *telemetryv1alpha1.ConsistencyState, now time.Time) int64 {
	sent := state.GetRepairSent()
	if window := state.GetRepairWindowAt(); window == nil || now.Before(window.AsTime()) || now.Sub(window.AsTime()) >= RepairWindow {
		sent = 0
	}
	return max(0, min(AutoRepairCommands, AutoRepairHourly-sent))
}

// NextRepairCommand is the key command of the cycle that is to be sent next: the first that has no status, or nil when
// every command that the cycle made has been sent or skipped.
func NextRepairCommand(cycle *telemetryv1alpha1.ConsistencyCycle) *telemetryv1alpha1.ConsistencyRepairCommand {
	for _, command := range cycle.GetRepair().GetCommands() {
		if command.Status == "" {
			return command
		}
	}
	return nil
}

// Repaired is what a REPAIR cycle does when the key command that it sent is over. status says how it ended, anything
// other than CommandSucceeded being a failure, and message what the node said of it. A command that failed takes the
// others for the same table with it: they are not sent. When the last command of the table is over, the table is
// judged and the cycle goes on with the next one, which Repaired returns as Advance does: the request of the next stage,
// or nil with the stage REPAIR left in the cycle when there is another command to send, or nil with no stage when the
// cycle has nothing more to do.
func Repaired(cycle *telemetryv1alpha1.ConsistencyCycle, check *corev1alpha1.ConsistencyCheck, status, message string, now time.Time) *runtimev1alpha1.VerifyRequest {
	command := NextRepairCommand(cycle)
	if command != nil {
		if status != CommandSucceeded {
			status = CommandFailed
		}
		endCommand(command, status, message)
		if status == CommandFailed {
			for _, later := range cycle.Repair.Commands {
				if later.Status == "" && Key(later.Schema, later.Table) == Key(command.Schema, command.Table) {
					endCommand(later, CommandSkipped, "an earlier command for the table failed")
				}
			}
		}
	}
	if command != nil {
		// A table is settled as soon as all of its commands have ended. Other tables may still have
		// commands waiting, so settling only after the whole cycle would lose a failed table's result.
		pendingTable := slices.ContainsFunc(cycle.Repair.Commands, func(later *telemetryv1alpha1.ConsistencyRepairCommand) bool {
			return later.Status == "" && Key(later.Schema, later.Table) == Key(command.Schema, command.Table)
		})
		if !pendingTable {
			settleRepair(cycle, command.Schema, command.Table, "", now)
		}
	}
	if NextRepairCommand(cycle) != nil {
		cycle.Stage = StageRepair
		return nil
	}
	return nextSlice(cycle, check, now)
}

// endCommand records how a command ended. The keys are not kept after that: the command has done what they are for.
func endCommand(command *telemetryv1alpha1.ConsistencyRepairCommand, status, message string) {
	command.Status, command.Message = status, clip(message, MaxReasonBytes)
	command.Keys = nil
}

// skipUnsent ends the commands of a REPAIR cycle that were not sent when the cycle ended, and judges the tables that
// they were for. A command that was sent and whose end is not known is for the Manager to say: it hands it to Repaired.
func skipUnsent(cycle *telemetryv1alpha1.ConsistencyCycle, why string, now time.Time) {
	var tables []*telemetryv1alpha1.ConsistencyRepairCommand
	for _, command := range cycle.GetRepair().GetCommands() {
		if command.Status != "" {
			continue
		}
		endCommand(command, CommandSkipped, "the cycle ended before the command was sent")
		if !slices.ContainsFunc(tables, func(other *telemetryv1alpha1.ConsistencyRepairCommand) bool {
			return Key(other.Schema, other.Table) == Key(command.Schema, command.Table)
		}) {
			tables = append(tables, command)
		}
	}
	for _, command := range tables {
		settleRepair(cycle, command.Schema, command.Table, why, now)
	}
}

// settleRepair says in the record of a table what became of the commands that were sent for it, and what the table
// is now. A table whose commands all succeeded is REPAIRING, which is to be compared again, and one for which a command
// failed is DIFFERENT still. A table for which no command was sent is left as it is: nothing was tried, and no attempt
// is counted. why says what stopped the repair when it is not a command that failed.
func settleRepair(cycle *telemetryv1alpha1.ConsistencyCycle, schema, table, why string, now time.Time) {
	var sent, keys int64
	var failure string
	failed := false
	for _, command := range cycle.GetRepair().GetCommands() {
		if Key(command.Schema, command.Table) != Key(schema, table) {
			continue
		}
		switch command.Status {
		case CommandSucceeded:
			sent++
			keys += command.KeyCount
		case CommandFailed:
			sent++
			if !failed {
				failed, failure = true, command.Message
			}
		}
	}
	problem := problemNamed(cycle, schema, table)
	if problem == nil {
		return
	}
	if sent == 0 {
		if why == "" {
			why = "no command was sent"
		}
		problem.Reason = clip("repair was not carried out: "+why, MaxReasonBytes)
		return
	}
	problem.RepairAttempts++
	problem.LastRepairAt = timestamppb.New(now)
	if failed {
		problem.Reason = clip("repair failed: "+failure, MaxReasonBytes)
		return
	}
	if problem.Status == Different {
		Count(cycle.Counts, Different, -1)
		problem.Status = Repairing
		Count(cycle.Counts, Repairing, 1)
	}
	reason := fmt.Sprintf("corrected %d keys with %d commands, to be compared again", keys, sent)
	if problem.MoreDifferences {
		reason += "; more rows differ than were named"
	}
	problem.Reason = clip(reason, MaxReasonBytes)
}

// planRepair makes the key commands that correct the rows of a table from what its classification named, and adds
// them to the repair of the cycle. unit is the table as the classification was asked for it, said is the answer for it, and
// problem is the record that the cycle keeps of the table, which says what became of the plan. A plan that names no row
// to correct, for a reason that holds until something is changed, counts as an attempt, so that a table that nothing can
// correct is not taken again and again.
func planRepair(cycle *telemetryv1alpha1.ConsistencyCycle, check *corev1alpha1.ConsistencyCheck, unit, said *runtimev1alpha1.VerifyUnit, problem *telemetryv1alpha1.ConsistencyProblem, now time.Time) {
	repair := cycle.Repair
	if repair == nil || problem.Status != Different {
		return
	}
	attempt := func(reason string) {
		problem.RepairAttempts++
		problem.LastRepairAt = timestamppb.New(now)
		problem.Reason = clip("not corrected: "+reason, MaxReasonBytes)
	}
	total, limit := said.SourceOnly+said.TargetOnly+said.Changed, repairLimit(check)
	sourceSchema, sourceTable, nameable := repairSource(unit)
	switch {
	case !cycle.Manual && problem.RepairAttempts >= MaxRepairAttempts:
		problem.Reason = clip("not corrected: "+gaveUp(problem.RepairAttempts), MaxReasonBytes)
		return
	case problem.Partial || unit.Partial || said.Partial:
		// A budget limit can leave a bucket incomplete. A later comparison may include it.
		problem.Reason = "repair skipped because the comparison is incomplete. Run a complete comparison before retrying."
		return
	case !unit.Repairable:
		attempt(notRepairable(unit.RepairReason))
		return
	case !nameable || !validColumns(unit.KeyColumns):
		attempt("the source table or its key cannot be named in a command")
		return
	case !cycle.Manual && total > uint64(limit) && total > max(problem.SourceRows, problem.TargetRows)/10:
		attempt(fmt.Sprintf("%d rows differ, which is more than one tenth of the table and more than the %d that one repair corrects, so the table is better synchronized in full", total, limit))
		return
	}

	columns := unit.KeyColumns
	syncKeys := repairKeys(columns, said.SourceOnlyKeys, said.ChangedKeys)
	var deleteKeys [][]string
	var notes []string
	if said.SourceOnly+said.Changed > 0 && !repair.Upsert {
		syncKeys, notes = nil, append(notes, noUpsert)
	}
	if said.TargetOnly > 0 {
		switch {
		case !repair.DeleteExtra:
			notes = append(notes, noDelete)
		case !verifiedDeleteKeyFamilies(unit):
			notes = append(notes, noVerifiedDeleteKeys)
		default:
			deleteKeys = repairKeys(columns, said.TargetOnlyKeys)
		}
	}
	room := int(limit)
	syncKeys = syncKeys[:min(len(syncKeys), room)]
	room -= len(syncKeys)
	deleteKeys = deleteKeys[:min(len(deleteKeys), room)]

	var keys, commands int
	budgetCut := false
	for _, step := range []struct {
		action string
		keys   [][]string
	}{{SyncKeys, syncKeys}, {DeleteKeys, deleteKeys}} {
		for pending := step.keys; len(pending) > 0; {
			if repair.CommandsLeft < 1 {
				budgetCut = true
				break
			}
			chunk := commandKeys(columns, pending)
			command := &telemetryv1alpha1.ConsistencyRepairCommand{
				Schema: unit.Schema, Table: unit.Table, SourceSchema: sourceSchema, SourceTable: sourceTable,
				Action: step.action, KeyColumns: slices.Clone(columns), KeyCount: int64(len(chunk)),
			}
			for _, values := range chunk {
				command.Keys = append(command.Keys, &telemetryv1alpha1.ConsistencyKey{Values: values})
			}
			repair.Commands = append(repair.Commands, command)
			repair.CommandsLeft--
			keys += len(chunk)
			commands++
			pending = pending[len(chunk):]
		}
	}
	if keys == 0 {
		switch {
		case budgetCut && len(notes) == 0:
			problem.Reason = "not corrected: the key commands that one repair may send are used up"
		case len(notes) > 0:
			attempt(strings.Join(notes, "; "))
		default:
			attempt("no row that differs could be named in a command")
		}
		return
	}
	problem.LastRepairTotal = total
	problem.MoreDifferences = problem.Partial || uint64(keys) < total || budgetCut
	reason := fmt.Sprintf("correcting %d keys with %d commands", keys, commands)
	if len(notes) > 0 {
		reason += "; " + strings.Join(notes, "; ")
	}
	problem.Reason = clip(reason, MaxReasonBytes)
}

// verifiedDeleteKeyFamilies excludes text keys, since the verification hash and
// MySQL's text collation can disagree about whether two keys identify one row.
func verifiedDeleteKeyFamilies(unit *runtimev1alpha1.VerifyUnit) bool {
	if len(unit.KeyColumns) == 0 || len(unit.Columns) != len(unit.Families) {
		return false
	}
	for _, key := range unit.KeyColumns {
		index := slices.IndexFunc(unit.Columns, func(column string) bool { return strings.EqualFold(column, key) })
		if index < 0 {
			return false
		}
		switch unit.Families[index] {
		case runtimev1alpha1.VerifyFamilyNumber, runtimev1alpha1.VerifyFamilyTime:
		default:
			return false
		}
	}
	return true
}

// repairSource is the source table that the key commands for a table name, or false when the table is not filled from
// exactly one table, or from one that a command cannot name.
func repairSource(unit *runtimev1alpha1.VerifyUnit) (schema, table string, ok bool) {
	if len(unit.SourceTables) != 1 {
		return "", "", false
	}
	schema, table, found := strings.Cut(unit.SourceTables[0], ".")
	if !found || !metav1.ValidIdentifier(schema) || !metav1.ValidIdentifier(table) {
		return "", "", false
	}
	return schema, table, true
}

// validColumns reports whether a key command can name the key columns.
func validColumns(columns []string) bool {
	if len(columns) == 0 || len(columns) > runtimev1alpha1.MaxCommandKeyColumns {
		return false
	}
	seen := make(map[string]bool, len(columns))
	for _, column := range columns {
		folded := strings.ToLower(column)
		if !metav1.ValidIdentifier(column) || seen[folded] {
			return false
		}
		seen[folded] = true
	}
	return true
}

// repairKeys is the keys of the lists that a key command can name, each once, in the order that they are named in. A
// key that has not as many values as the table has key columns, or a value that is empty, is too long or is not printable
// text, is left out, as is a key that comes twice.
func repairKeys(columns []string, lists ...[]*runtimev1alpha1.KeyTuple) [][]string {
	var kept [][]string
	seen := make(map[string]bool)
	for _, list := range lists {
		for _, key := range list {
			values := key.GetValues()
			if !nameableKey(values, len(columns)) || KeyMayBeTruncated(values) {
				continue
			}
			var identity strings.Builder
			for _, value := range values {
				fmt.Fprintf(&identity, "%d:%s", len(value), value)
			}
			if seen[identity.String()] {
				continue
			}
			seen[identity.String()] = true
			kept = append(kept, slices.Clone(values))
		}
	}
	return kept
}

// KeyMayBeTruncated reports whether an old node could have emitted the same
// tuple by truncating a longer key component at a UTF-8 character boundary.
func KeyMayBeTruncated(values []string) bool {
	return slices.ContainsFunc(values, func(value string) bool {
		return len(value) >= runtimev1alpha1.MaxVerifyKeyValue-utf8.UTFMax+1 && len(value) <= runtimev1alpha1.MaxVerifyKeyValue
	})
}

func nameableKey(values []string, columns int) bool {
	if len(values) != columns {
		return false
	}
	for _, value := range values {
		if value == "" || len(value) > runtimev1alpha1.MaxCommandKeyValue || !utf8.ValidString(value) || strings.ContainsFunc(value, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
			return false
		}
	}
	return true
}

// commandKeys is the keys that the next command takes: as many of them from the front as a command names, by their
// number and by the bytes that they and the names of the columns come to.
func commandKeys(columns []string, keys [][]string) [][]string {
	size := 0
	for _, column := range columns {
		size += len(column)
	}
	for count, values := range keys {
		for _, value := range values {
			size += len(value)
		}
		// A command takes one key at least, so that what is left of the keys always gets shorter.
		if count > 0 && (count >= runtimev1alpha1.MaxCommandKeys || size > runtimev1alpha1.MaxCommandKeyBytes) {
			return keys[:count]
		}
	}
	return keys
}
