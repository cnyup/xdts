package consistency

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	// Eventual is the mode in which both sides are read as they are, and a difference is taken for real once it has
	// been seen twice. It is the only mode that there is: a check that does not name one has it.
	Eventual = "EVENTUAL"

	// DefaultIntervalSeconds, MinIntervalSeconds and MaxIntervalSeconds bound the time between the starts of two
	// cycles of a check.
	DefaultIntervalSeconds = 3600
	MinIntervalSeconds     = 60
	MaxIntervalSeconds     = 7 * 24 * 3600
	// DefaultRecheckSeconds, MinRecheckSeconds and MaxRecheckSeconds bound how long a table whose difference was
	// seen for the first time waits to be compared again.
	DefaultRecheckSeconds = 30
	MinRecheckSeconds     = 1
	MaxRecheckSeconds     = 3600
	// DefaultMaxRows limits the number of rows scanned per target table.
	DefaultMaxRows = 100_000
	MaxRows        = runtimev1alpha1.MaxVerifyRows
	// DefaultRepairLimit and MaxRepairLimit bound the repair keys per table.
	DefaultRepairLimit = 1000
	MaxRepairLimit     = 100_000
	// MaxPatterns is how many include and exclude patterns a check has, each.
	MaxPatterns = runtimev1alpha1.MaxVerifyPatterns
	// MaxNameBytes and MaxDescriptionBytes bound the text of a check.
	MaxNameBytes        = 128
	MaxDescriptionBytes = 1024
)

// Normalize trims text, deduplicates patterns and supplies defaults for omitted limits.
// It preserves the enabled flag and leaves invalid values for Validate to reject.
func Normalize(check *corev1alpha1.ConsistencyCheck) {
	check.Name = strings.TrimSpace(check.Name)
	check.Description = strings.TrimSpace(check.Description)
	check.ConsistencyMode = strings.TrimSpace(check.ConsistencyMode)
	check.Include = patterns(check.Include)
	check.Exclude = patterns(check.Exclude)
	if check.IntervalSeconds == 0 {
		check.IntervalSeconds = DefaultIntervalSeconds
	}
	if check.RecheckSeconds == 0 {
		check.RecheckSeconds = DefaultRecheckSeconds
	}
	if check.MaxRows == 0 {
		check.MaxRows = DefaultMaxRows
	}
	if check.ConsistencyMode == "" {
		check.ConsistencyMode = Eventual
	}
	if check.RepairLimit == 0 {
		check.RepairLimit = DefaultRepairLimit
	}
}

// patterns trims the patterns and drops those that are empty and those that come twice. What is left is a list,
// possibly an empty one, never none.
func patterns(list []string) []string {
	kept := make([]string, 0, len(list))
	for _, pattern := range list {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}
		duplicate := false
		for _, earlier := range kept {
			duplicate = duplicate || earlier == pattern
		}
		if !duplicate {
			kept = append(kept, pattern)
		}
	}
	return kept
}

// Validate checks a normalized consistency check, including name uniqueness within its pipeline.
func Validate(check *corev1alpha1.ConsistencyCheck, checks []*corev1alpha1.ConsistencyCheck, pipelines []*corev1alpha1.Pipeline) error {
	if check.Name == "" || len(check.Name) > MaxNameBytes || !plainText(check.Name) {
		return fmt.Errorf("consistency check name is required, at most %d bytes, without control characters", MaxNameBytes)
	}
	if len(check.Description) > MaxDescriptionBytes || !utf8.ValidString(check.Description) {
		return fmt.Errorf("consistency check description must be text of at most %d bytes", MaxDescriptionBytes)
	}
	found := false
	for _, pipeline := range pipelines {
		found = found || pipeline.Id == check.PipelineId
	}
	if !found {
		return errors.New("consistency check pipeline does not exist")
	}
	for _, other := range checks {
		if other.Id != check.Id && other.PipelineId == check.PipelineId && other.Name == check.Name {
			return errors.New("consistency check name is already in use for the pipeline")
		}
	}
	if check.IntervalSeconds < MinIntervalSeconds || check.IntervalSeconds > MaxIntervalSeconds {
		return fmt.Errorf("consistency check interval must be between %d and %d seconds", MinIntervalSeconds, MaxIntervalSeconds)
	}
	if check.RecheckSeconds < MinRecheckSeconds || check.RecheckSeconds > MaxRecheckSeconds {
		return fmt.Errorf("consistency check recheck must be between %d and %d seconds", MinRecheckSeconds, MaxRecheckSeconds)
	}
	if check.MaxRows < 1 || check.MaxRows > MaxRows {
		return fmt.Errorf("consistency check max rows must be between 1 and %d", MaxRows)
	}
	if check.RepairLimit < 1 || check.RepairLimit > MaxRepairLimit {
		return fmt.Errorf("consistency check repair limit must be between 1 and %d keys", MaxRepairLimit)
	}
	if check.ConsistencyMode != Eventual {
		return errors.New("consistency check mode must be EVENTUAL")
	}
	for name, list := range map[string][]string{"include": check.Include, "exclude": check.Exclude} {
		if len(list) > MaxPatterns {
			return fmt.Errorf("consistency check %s allows at most %d patterns", name, MaxPatterns)
		}
		for _, pattern := range list {
			if !runtimev1alpha1.ValidVerifyPattern(pattern) || !strings.ContainsAny(pattern, ".*?") {
				return fmt.Errorf("consistency check %s patterns must be schema.table names with * and ? as wildcards, at most %d bytes, without quotes", name, runtimev1alpha1.MaxVerifyPatternLen)
			}
		}
	}
	return nil
}

// plainText reports whether text is valid UTF-8 without control characters.
func plainText(text string) bool {
	return utf8.ValidString(text) && !strings.ContainsFunc(text, unicode.IsControl)
}
