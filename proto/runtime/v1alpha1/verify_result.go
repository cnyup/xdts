package v1alpha1

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// The bounds of what a node says in the answer to a verify command, besides those of what it is asked. The Manager
// keeps part of an answer and sends part of it back in the next request, so what it takes up is held to them.
const (
	// MaxVerifyReasonBytes is the longest reason that a stage gives for a table, or for a table that cannot be
	// repaired by its keys.
	MaxVerifyReasonBytes = 8 << 10
	// MaxVerifySourceTables is how many source tables one target table is said to be filled from, and
	// MaxVerifySourceNameBytes the longest name of one.
	MaxVerifySourceTables    = 10_000
	MaxVerifySourceNameBytes = 512
	// MaxVerifyFingerprintBytes is the longest fingerprint of the differences of a table.
	MaxVerifyFingerprintBytes = 64
)

// Validate checks the answer of a node against the request that it answers: that it is for the stage that was
// asked, that it names no table that was not asked and none twice, and that what it says of each table is what the
// stage gives, within bounds. A request that is made of what a stage answered, as the next stage is, is valid
// when the answer is, so the Manager sends nothing that a node refuses. A field that a stage does not give is not
// read, and so is not looked at.
func (x *VerifyResult) Validate(asked *VerifyRequest) error {
	if x == nil || asked == nil {
		return errors.New("verify answer and request are required")
	}
	if x.Stage != asked.Stage {
		return errors.New("verify answer is for another stage")
	}
	if len(x.Units) > MaxVerifyUnits {
		return fmt.Errorf("verify answer holds at most %d tables", MaxVerifyUnits)
	}
	if asked.Stage == VerifyScan {
		return x.validateScan(asked)
	}
	if !x.Done || x.Cursor != "" {
		return errors.New("only a scan gives a cursor, and is not done while it does")
	}
	return x.validateUnits(asked)
}

// validateScan checks the slice of tables that a scan gives. The tables are in the order of their names, after the
// cursor that was asked, and the cursor that is given is the last of them, so that every slice goes further than
// the one before and a scan comes to an end.
func (x *VerifyResult) validateScan(asked *VerifyRequest) error {
	if len(x.Units) > int(asked.MaxUnits) {
		return fmt.Errorf("scan answer holds more than the %d tables that were asked for", asked.MaxUnits)
	}
	previous := asked.Cursor
	folded := make(map[string]bool, len(x.Units))
	for _, unit := range x.Units {
		if unit == nil {
			return errors.New("scan answer holds an empty table")
		}
		if !validVerifyName(unit.Schema) || !validVerifyName(unit.Table) {
			return errors.New("scan answer names a table that is not a name")
		}
		name := unit.Schema + "." + unit.Table
		if name <= previous {
			return errors.New("scan answer lists tables out of order, or tables that the cursor is past")
		}
		previous = name
		if err := unit.validateStatus(); err != nil {
			return fmt.Errorf("table %s: %w", name, err)
		}
		if err := unit.validateSources(); err != nil {
			return fmt.Errorf("table %s: %w", name, err)
		}
		if unit.Status != "" {
			continue
		}
		// A table that was digested is asked of the next stage as it is, so it has to be one that stage takes.
		if err := unit.validateInput(VerifyCompare); err != nil {
			return fmt.Errorf("table %s: %w", name, err)
		}
		if unit.SourceRows > asked.MaxRows {
			return fmt.Errorf("table %s: more rows than the %d that were allowed", name, asked.MaxRows)
		}
		lower := strings.ToLower(name)
		if folded[lower] {
			return fmt.Errorf("table %s: another table has the same name but for case", name)
		}
		folded[lower] = true
	}
	if x.Done {
		if x.Cursor != "" {
			return errors.New("a scan that is done gives no cursor")
		}
		return nil
	}
	if len(x.Units) == 0 {
		return errors.New("a scan that is not done gives tables")
	}
	last := x.Units[len(x.Units)-1]
	if x.Cursor != last.Schema+"."+last.Table || !ValidVerifyPattern(x.Cursor) {
		return errors.New("scan cursor is not the last of its tables, or is not a name that a cursor can hold")
	}
	return nil
}

// validateUnits checks the tables that a stage other than the scan answers, which are tables that it was asked.
func (x *VerifyResult) validateUnits(asked *VerifyRequest) error {
	byName := make(map[string]*VerifyUnit, len(asked.Units))
	for _, unit := range asked.Units {
		byName[strings.ToLower(unit.GetSchema()+"."+unit.GetTable())] = unit
	}
	limit := int(asked.SampleLimit)
	if limit == 0 {
		limit = MaxVerifySamples
	}
	seen := make(map[string]bool, len(x.Units))
	lines := 0
	for _, unit := range x.Units {
		if unit == nil {
			return errors.New("verify answer holds an empty table")
		}
		name := strings.ToLower(unit.Schema + "." + unit.Table)
		original := byName[name]
		switch {
		case original == nil:
			return errors.New("verify answer names a table that was not asked")
		case seen[name]:
			return errors.New("verify answer names a table twice")
		case unit.Schema != original.Schema || unit.Table != original.Table:
			return errors.New("verify answer names a table in other case than it was asked")
		}
		seen[name] = true
		if err := unit.validateStatus(); err != nil {
			return fmt.Errorf("table %s.%s: %w", unit.Schema, unit.Table, err)
		}
		if unit.Status != "" {
			continue
		}
		var err error
		switch asked.Stage {
		case VerifyCompare:
			err = unit.validateCompared(original)
		case VerifyDetailSource:
			lines += len(unit.Lines)
			err = unit.validateListed(original)
		case VerifyClassify:
			err = unit.validateClassified(limit)
		}
		if err != nil {
			return fmt.Errorf("table %s.%s: %w", unit.Schema, unit.Table, err)
		}
	}
	if lines > MaxVerifyLines {
		return fmt.Errorf("verify answer holds at most %d rows", MaxVerifyLines)
	}
	return nil
}

// validateStatus checks what a stage says of a table that it could not judge.
func (u *VerifyUnit) validateStatus() error {
	switch u.Status {
	case "", VerifyUnsupported, VerifyIncomplete, VerifyFailed:
	default:
		return errors.New("unknown status")
	}
	if len(u.Reason) > MaxVerifyReasonBytes || !utf8.ValidString(u.Reason) {
		return errors.New("reason is too long or not text")
	}
	return nil
}

// validateSources checks what a scan says of the source tables of a target table.
func (u *VerifyUnit) validateSources() error {
	if len(u.RepairReason) > MaxVerifyReasonBytes || !utf8.ValidString(u.RepairReason) {
		return errors.New("repair reason is too long or not text")
	}
	if len(u.SourceTables) > MaxVerifySourceTables {
		return fmt.Errorf("the table is filled from more than %d source tables", MaxVerifySourceTables)
	}
	for _, name := range u.SourceTables {
		if name == "" || len(name) > MaxVerifySourceNameBytes || !utf8.ValidString(name) || strings.ContainsFunc(name, isControl) {
			return errors.New("a source table has no name, or one that is too long or not text")
		}
	}
	return nil
}

// validateCompared checks what the stage that reads the target says of a table that it compared: the buckets in
// which it differs, which are among those that the table has, and the fingerprint of the differences, which is
// there when there are some and only then.
func (u *VerifyUnit) validateCompared(asked *VerifyUnit) error {
	seen := make(map[uint32]bool, len(u.Different))
	for _, bucket := range u.Different {
		if bucket >= asked.Buckets || seen[bucket] {
			return errors.New("differing buckets must be distinct and below the bucket count")
		}
		seen[bucket] = true
	}
	if (len(u.Different) > 0) != (u.Fingerprint != "") || len(u.Fingerprint) > MaxVerifyFingerprintBytes || u.Fingerprint != "" && !ValidVerifyPattern(u.Fingerprint) {
		return errors.New("differences have a fingerprint, and nothing else has")
	}
	return nil
}

// validateListed checks what the stage that reads the source says of a table: the rows of the buckets that it
// listed, which are among those that it was asked to.
func (u *VerifyUnit) validateListed(asked *VerifyUnit) error {
	wanted := make(map[uint32]bool, len(asked.Different))
	for _, bucket := range asked.Different {
		wanted[bucket] = true
	}
	seen := make(map[uint32]bool, len(u.Different))
	for _, bucket := range u.Different {
		if !wanted[bucket] || seen[bucket] {
			return errors.New("rows are listed for buckets that were not asked for, or for one twice")
		}
		seen[bucket] = true
	}
	return validateLines(u.Lines)
}

// validateClassified checks what the stage that reads the target says of the rows of a table that differ: the keys
// that it names are no more than it was asked to name, of each kind.
func (u *VerifyUnit) validateClassified(limit int) error {
	for _, keys := range [][]*KeyTuple{u.SourceOnlyKeys, u.TargetOnlyKeys, u.ChangedKeys} {
		if len(keys) > limit {
			return fmt.Errorf("more keys named than the %d that were asked for", limit)
		}
		for _, key := range keys {
			if key == nil || validateKeyValues(key.Values) != nil {
				return errors.New("a key is empty, or has too many values, or a value that is too long or not text")
			}
		}
	}
	return nil
}

// validVerifyName reports whether text can be named by a table or a schema in an answer: not empty, as much as a
// name may be, text without control characters. It is not the identifiers that a check can compare, which are fewer:
// a table with another kind of name is named so that it can be said to be unsupported.
func validVerifyName(text string) bool {
	return text != "" && len(text) <= MaxVerifyPatternLen && utf8.ValidString(text) && !strings.ContainsFunc(text, isControl)
}

// validateLines checks the rows that a table is asked, or answers, with.
func validateLines(lines []*VerifyRow) error {
	for _, line := range lines {
		if line == nil {
			return errors.New("row is empty or has too many key values")
		}
		if err := validateKeyValues(line.Key); err != nil {
			return err
		}
	}
	return nil
}

// validateKeyValues checks the values of a key, which travel as text.
func validateKeyValues(values []string) error {
	if len(values) > MaxVerifyKeyColumns {
		return errors.New("row is empty or has too many key values")
	}
	for _, value := range values {
		if len(value) > MaxVerifyKeyValue || !utf8.ValidString(value) {
			return errors.New("key value is too long or not text")
		}
	}
	return nil
}
