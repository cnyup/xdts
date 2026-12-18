package v1alpha1

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// The stages of a consistency check, as VerifyRequest.Stage names them.
const (
	// VerifyScan reads the source tables of the target tables that the check covers, and digests them.
	VerifyScan = "SCAN"
	// VerifyCompare reads the target tables, digests them the same way and names the buckets that differ.
	VerifyCompare = "COMPARE"
	// VerifyDetailSource reads the rows of the source that lie in the differing buckets.
	VerifyDetailSource = "DETAIL_SOURCE"
	// VerifyClassify reads the rows of the target in the differing buckets and sets them against the source's.
	VerifyClassify = "CLASSIFY"
)

// CapabilityVerify advertises support for consistency check commands.
const CapabilityVerify = "verify"

// CapabilityVerifyRepair advertises support for returning repair keys during classification.
const CapabilityVerifyRepair = "verify-repair"

// CapabilityVerifyRepairDelete advertises support for checking the key types again before a repair deletes rows.
const CapabilityVerifyRepairDelete = "verify-repair-delete"

// What a stage says of a table that it could not judge, in VerifyUnit.Status.
const (
	// VerifyUnsupported marks a table that a check cannot take, with the reason.
	VerifyUnsupported = "UNSUPPORTED"
	// VerifyIncomplete marks a table that was too large to be read, so nothing is known of its consistency.
	VerifyIncomplete = "INCOMPLETE"
	// VerifyFailed marks a table that could not be read.
	VerifyFailed = "FAILED"
)

// VerifyBusy is what a node answers a stage with when it is doing another: a node does one stage at a time, and the
// Manager asks again later.
const VerifyBusy = "verification is already running on this node"

// The value families that rows are compared by, in VerifyUnit.Families. A column belongs to one by its type, and
// the two sides of a table have to agree on the family of each compared column.
const (
	VerifyFamilyNumber = "n"
	VerifyFamilyFloat  = "f"
	VerifyFamilyTime   = "t"
	VerifyFamilyText   = "s"
	VerifyFamilyBinary = "b"
)

// The bounds of what a verify command carries and answers. They keep a request that was damaged or made by a
// peer that is wrong from making a node read or hold more than a check needs.
const (
	// MaxVerifyPatterns is how many include and exclude patterns a request holds, each, and the longest of them.
	MaxVerifyPatterns   = 256
	MaxVerifyPatternLen = 256
	// MaxVerifyRows is the most rows that one target table may hold for a check to cover it.
	MaxVerifyRows = 1_000_000
	// MaxVerifyUnits is how many tables one request or answer holds.
	MaxVerifyUnits = 1000
	// MaxVerifySliceBytes is the most digest bytes that a slice of tables asks for.
	MaxVerifySliceBytes = 8 << 20
	// MaxVerifyBuckets is the number of buckets of a digest that is not folded, and VerifyBucketBytes the size
	// of a bucket: the number of rows as 4 bytes, the sum and the xor of the row hashes as 8 bytes each.
	MaxVerifyBuckets  = 1024
	VerifyBucketBytes = 20
	// MaxVerifyColumns is how many columns a table is compared by.
	MaxVerifyColumns = 1024
	// MaxVerifyDifferentBuckets is how many differing buckets a detail stage looks at in one table.
	MaxVerifyDifferentBuckets = 32
	// MaxVerifyLines is how many rows a detail answer or a classify request holds in all.
	MaxVerifyLines = 8000
	// MaxVerifySamples is how many keys of each kind an answer names for a table when the request does not say, and
	// what a check keeps of them as samples.
	MaxVerifySamples = 100
	// MaxVerifyRepairKeys is how many keys of each kind a classification may be asked to name for a table, which is
	// what a repair takes: no more rows than a detail stage lists are ever there to be named.
	MaxVerifyRepairKeys = MaxVerifyLines
	// MaxVerifyKeyColumns and MaxVerifyKeyValue bound the key of a row that travels as text.
	MaxVerifyKeyColumns = 64
	MaxVerifyKeyValue   = 256
)

// ValidateVerify checks the request of a verify command for what its stage takes in. It accepts nothing that the
// stage does not use, so a request cannot carry more than it says.
func (x *Command) ValidateVerify() error {
	if x == nil || !VerifyAction(x.Action) || x.Verify == nil {
		return errors.New("command does not carry a verify request")
	}
	if !x.Position.IsZero() || x.SourceConfig != nil || len(x.KeyColumns) > 0 || len(x.Keys) > 0 {
		return errors.New("verify command carries arguments that it does not use")
	}
	return x.Verify.Validate()
}

// Validate checks the stage, the deadline and what the stage takes in.
func (x *VerifyRequest) Validate() error {
	if x == nil {
		return errors.New("verify request is required")
	}
	if x.Deadline == nil || x.Deadline.CheckValid() != nil || metav1.Time(x.Deadline).IsZero() {
		return errors.New("verify request requires a deadline")
	}
	switch x.Stage {
	case VerifyScan, VerifyCompare, VerifyDetailSource, VerifyClassify:
	default:
		return errors.New("unsupported verify stage")
	}
	if x.Stage != VerifyScan && (len(x.Include) > 0 || len(x.Exclude) > 0 || x.Cursor != "" || x.MaxRows != 0 || x.MaxUnits != 0 || x.MaxBytes != 0) {
		return errors.New("verify request carries scan arguments that its stage does not use")
	}
	if x.Stage != VerifyClassify && x.SampleLimit != 0 {
		return errors.New("verify request carries a sample limit that its stage does not use")
	}
	switch x.Stage {
	case VerifyScan:
		if len(x.Units) > 0 {
			return errors.New("scan does not take tables")
		}
		return x.validateScan()
	case VerifyCompare, VerifyDetailSource, VerifyClassify:
		if len(x.Units) == 0 || len(x.Units) > MaxVerifyUnits {
			return fmt.Errorf("verify request requires 1 to %d tables", MaxVerifyUnits)
		}
		if x.Stage == VerifyClassify && x.SampleLimit > MaxVerifyRepairKeys {
			return fmt.Errorf("verify request names at most %d keys of each kind", MaxVerifyRepairKeys)
		}
		lines := 0
		seen := make(map[string]bool, len(x.Units))
		for _, unit := range x.Units {
			if unit == nil {
				return errors.New("verify request holds an empty table")
			}
			name := strings.ToLower(unit.GetSchema() + "." + unit.GetTable())
			if seen[name] {
				return errors.New("verify request names a table twice")
			}
			seen[name] = true
			if err := unit.validateInput(x.Stage); err != nil {
				return fmt.Errorf("table %s.%s: %w", unit.GetSchema(), unit.GetTable(), err)
			}
			lines += len(unit.Lines)
		}
		if lines > MaxVerifyLines {
			return fmt.Errorf("verify request holds at most %d rows", MaxVerifyLines)
		}
		return nil
	default:
		return errors.New("unsupported verify stage")
	}
}

func (x *VerifyRequest) validateScan() error {
	if len(x.Include) > MaxVerifyPatterns || len(x.Exclude) > MaxVerifyPatterns {
		return fmt.Errorf("scan takes at most %d include and %d exclude patterns", MaxVerifyPatterns, MaxVerifyPatterns)
	}
	for _, pattern := range append(append([]string(nil), x.Include...), x.Exclude...) {
		if !ValidVerifyPattern(pattern) {
			return errors.New("scan patterns must be non-empty printable text without quotes, at most 256 bytes")
		}
	}
	if x.Cursor != "" && !ValidVerifyPattern(x.Cursor) {
		return errors.New("scan cursor is not a table name")
	}
	if x.MaxRows == 0 || x.MaxRows > MaxVerifyRows {
		return fmt.Errorf("scan requires 1 to %d rows per table", MaxVerifyRows)
	}
	if x.MaxUnits == 0 || x.MaxUnits > MaxVerifyUnits {
		return fmt.Errorf("scan requires 1 to %d tables in a slice", MaxVerifyUnits)
	}
	if x.MaxBytes == 0 || x.MaxBytes > MaxVerifySliceBytes {
		return fmt.Errorf("scan requires 1 to %d bytes in a slice", MaxVerifySliceBytes)
	}
	return nil
}

// validateInput checks the fields that stage takes in of a table.
func (u *VerifyUnit) validateInput(stage string) error {
	if !metav1.ValidIdentifier(u.Schema) || !metav1.ValidIdentifier(u.Table) {
		return errors.New("schema and table must be valid identifiers")
	}
	if !ValidBucketCount(u.Buckets) {
		return errors.New("bucket count must be a power of two up to 1024")
	}
	if len(u.Different) > MaxVerifyDifferentBuckets || stage == VerifyCompare && len(u.Different) > 0 {
		return errors.New("differing buckets are not taken in here, or there are too many")
	}
	if stage != VerifyCompare && len(u.Different) == 0 {
		return errors.New("table requires the buckets to look at")
	}
	seen := make(map[uint32]bool, len(u.Different))
	for _, bucket := range u.Different {
		if bucket >= u.Buckets || seen[bucket] {
			return errors.New("differing buckets must be distinct and below the bucket count")
		}
		seen[bucket] = true
	}
	if len(u.Columns) == 0 || len(u.Columns) > MaxVerifyColumns || len(u.Families) != len(u.Columns) {
		return fmt.Errorf("table requires 1 to %d compared columns, each with a value family", MaxVerifyColumns)
	}
	columns := make(map[string]bool, len(u.Columns))
	for index, column := range u.Columns {
		folded := strings.ToLower(column)
		if !metav1.ValidIdentifier(column) || columns[folded] {
			return errors.New("compared columns must be distinct valid identifiers")
		}
		columns[folded] = true
		switch u.Families[index] {
		case VerifyFamilyNumber, VerifyFamilyFloat, VerifyFamilyTime, VerifyFamilyText, VerifyFamilyBinary:
		default:
			return errors.New("unknown value family")
		}
	}
	if u.Keyless == (len(u.KeyColumns) > 0) || len(u.KeyColumns) > MaxVerifyKeyColumns {
		return errors.New("a table is identified either by key columns or by its whole row")
	}
	for _, key := range u.KeyColumns {
		if !columns[strings.ToLower(key)] {
			return errors.New("key columns must be compared columns")
		}
	}
	if stage == VerifyCompare {
		if len(u.Digest) != int(u.Buckets)*VerifyBucketBytes {
			return errors.New("digest does not fit the number of buckets")
		}
		return nil
	}
	if len(u.Digest) > 0 {
		return errors.New("digest is not taken in here")
	}
	if stage == VerifyDetailSource {
		if len(u.Lines) > 0 {
			return errors.New("rows are not taken in here")
		}
		return nil
	}
	return validateLines(u.Lines)
}

// VerifyAction reports whether action is the command of a consistency check.
func VerifyAction(action string) bool { return action == "verify" }

// ValidVerifyPattern reports whether text can be a table name wildcard or a cursor: non-empty printable text,
// at most MaxVerifyPatternLen bytes, without quotes.
func ValidVerifyPattern(text string) bool {
	if text == "" || len(text) > MaxVerifyPatternLen || !utf8.ValidString(text) {
		return false
	}
	return !strings.ContainsFunc(text, func(r rune) bool { return isControl(r) || r == '`' || r == '\'' || r == '"' })
}

// ValidBucketCount reports whether n is a number of buckets that a digest can be folded to: a power of two
// that is at most MaxVerifyBuckets.
func ValidBucketCount(n uint32) bool { return n >= 1 && n <= MaxVerifyBuckets && n&(n-1) == 0 }
