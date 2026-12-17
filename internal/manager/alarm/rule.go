package alarm

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// Period is a stretch of the day, in minutes after midnight. Its start is in it and its end is not.
type Period struct{ Start, End int }

// ParsePeriods reads periods written as HH:MM-HH:MM and separated by commas, such as
// "08:00-22:00,23:00-24:00". Text that is empty has none, and a rule with no periods is active all day.
func ParsePeriods(text string) ([]Period, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, nil
	}
	parts := strings.Split(text, ",")
	if len(parts) > MaxPeriods {
		return nil, fmt.Errorf("alarm rule periods allow at most %d periods", MaxPeriods)
	}
	periods := make([]Period, 0, len(parts))
	for _, part := range parts {
		start, end, found := strings.Cut(strings.TrimSpace(part), "-")
		from, validFrom := parseClock(start, false)
		to, validTo := parseClock(end, true)
		if !found || !validFrom || !validTo || from >= to {
			return nil, errors.New("alarm rule periods must be HH:MM-HH:MM with the start before the end, separated by commas")
		}
		periods = append(periods, Period{Start: from, End: to})
	}
	return periods, nil
}

// parseClock reads H:MM or HH:MM as minutes after midnight. Only an end may be 24:00.
func parseClock(text string, end bool) (int, bool) {
	hours, minutes, found := strings.Cut(strings.TrimSpace(text), ":")
	if !found || len(hours) < 1 || len(hours) > 2 || len(minutes) != 2 || !digits(hours) || !digits(minutes) {
		return 0, false
	}
	hour, minute := atoi(hours), atoi(minutes)
	if end && hour == 24 && minute == 0 {
		return 24 * 60, true
	}
	if hour > 23 || minute > 59 {
		return 0, false
	}
	return hour*60 + minute, true
}

func digits(text string) bool {
	for _, r := range text {
		if r < '0' || r > '9' {
			return false
		}
	}
	return text != ""
}

func atoi(text string) int {
	value := 0
	for _, r := range text {
		value = value*10 + int(r-'0')
	}
	return value
}

// Within reports whether the time of day of t is in one of the periods. With no periods it always is.
func Within(periods []Period, t time.Time) bool {
	if len(periods) == 0 {
		return true
	}
	minute := t.Hour()*60 + t.Minute()
	for _, period := range periods {
		if minute >= period.Start && minute < period.End {
			return true
		}
	}
	return false
}

// ParseKeywords reads the keywords of an EXCEPTION rule, separated by commas. Spaces around a keyword
// are not part of it, and a keyword that is empty is left out.
func ParseKeywords(text string) ([]string, error) {
	var words []string
	for _, part := range strings.Split(text, ",") {
		word := strings.TrimSpace(part)
		if word == "" {
			continue
		}
		if len(word) > MaxKeywordBytes || !plainText(word) {
			return nil, fmt.Errorf("alarm rule keywords must be text of at most %d bytes without control characters", MaxKeywordBytes)
		}
		words = append(words, word)
	}
	if len(words) == 0 {
		return nil, errors.New("alarm rule keywords are required for the EXCEPTION monitor")
	}
	if len(words) > MaxKeywords {
		return nil, fmt.Errorf("alarm rule keywords allow at most %d keywords", MaxKeywords)
	}
	return words, nil
}

// Matches reports whether text holds one of the keywords, whatever the case of either.
func Matches(words []string, text string) bool {
	lower := strings.ToLower(text)
	for _, word := range words {
		if strings.Contains(lower, strings.ToLower(word)) {
			return true
		}
	}
	return false
}

// plainText reports whether text is valid UTF-8 without control characters.
func plainText(text string) bool {
	return utf8.ValidString(text) && !strings.ContainsFunc(text, unicode.IsControl)
}

// Names reads the receivers that a rule names: a list of names separated by commas.
func Names(text string) []string { return names(text) }

// names reads a list of names separated by commas, as a rule keeps its receivers.
func names(text string) []string {
	var result []string
	for _, part := range strings.Split(text, ",") {
		if name := strings.TrimSpace(part); name != "" {
			result = append(result, name)
		}
	}
	return result
}

// Normalize puts a rule in the form that it is kept in: no spaces around its text, its receivers,
// keywords and periods written without the spaces between them, and the settings that it leaves out given the
// values that it takes then: the threshold of a CONSISTENCY rule, and for a rule that recovers its pipeline by
// itself the ones of its recovery. What cannot be read is left as it is, for ValidateRule to refuse.
func Normalize(rule *corev1alpha1.AlarmRule) {
	rule.Name = strings.TrimSpace(rule.Name)
	rule.Description = strings.TrimSpace(rule.Description)
	rule.MonitorName = strings.TrimSpace(rule.MonitorName)
	rule.Receiver = strings.Join(names(rule.Receiver), ",")
	if words, err := ParseKeywords(rule.Match); err == nil {
		rule.Match = strings.Join(words, ",")
	} else {
		rule.Match = strings.TrimSpace(rule.Match)
	}
	if _, err := ParsePeriods(rule.Periods); err == nil {
		var parts []string
		for _, part := range strings.Split(rule.Periods, ",") {
			if part = strings.TrimSpace(part); part != "" {
				parts = append(parts, strings.ReplaceAll(part, " ", ""))
			}
		}
		rule.Periods = strings.Join(parts, ",")
	} else {
		rule.Periods = strings.TrimSpace(rule.Periods)
	}
	if rule.MonitorName == Consistency && rule.Threshold == 0 {
		rule.Threshold = DefaultConsistencyThreshold
	}
	if rule.AutoRecovery {
		if rule.RecoveryThreshold == 0 {
			rule.RecoveryThreshold = DefaultRecoveryThreshold
		}
		if rule.RecoveryLimit == 0 {
			rule.RecoveryLimit = DefaultRecoveryLimit
		}
	}
}

// ValidateRule refuses a rule, normalized, that the Manager should not keep. rules holds the rules as
// they will be, this one among them, and a rule is compared with the others of its pipeline only.
func ValidateRule(rule *corev1alpha1.AlarmRule, rules []*corev1alpha1.AlarmRule, pipelines []*corev1alpha1.Pipeline, receivers []*corev1alpha1.NotificationReceiver) error {
	if rule.Name == "" || len(rule.Name) > MaxNameBytes || !plainText(rule.Name) {
		return fmt.Errorf("alarm rule name is required, at most %d bytes, without control characters", MaxNameBytes)
	}
	if len(rule.Description) > MaxDescriptionBytes || !utf8.ValidString(rule.Description) {
		return fmt.Errorf("alarm rule description must be text of at most %d bytes", MaxDescriptionBytes)
	}
	found := false
	for _, pipeline := range pipelines {
		if pipeline.Id == rule.PipelineId {
			found = true
		}
	}
	if !found {
		return errors.New("alarm rule pipeline does not exist")
	}
	for _, other := range rules {
		if other.Id != rule.Id && other.PipelineId == rule.PipelineId && other.Name == rule.Name {
			return errors.New("alarm rule name is already in use for the pipeline")
		}
	}
	if !Known(rule.MonitorName) {
		return errors.New("alarm rule monitor must be DELAYTIME, PIPELINETIMEOUT, POSITIONTIMEOUT, PROCESSTIMEOUT, NODEOFFLINE, CONSISTENCY or EXCEPTION")
	}
	if Thresholded(rule.MonitorName) {
		if err := validateThreshold(rule); err != nil {
			return err
		}
		if rule.Match != "" {
			return errors.New("alarm rule keywords belong to the EXCEPTION monitor only")
		}
	} else {
		if rule.Threshold != 0 {
			return errors.New("the EXCEPTION monitor takes keywords, not a threshold")
		}
		if _, err := ParseKeywords(rule.Match); err != nil {
			return err
		}
	}
	if _, err := ParsePeriods(rule.Periods); err != nil {
		return err
	}
	if rule.IntervalSeconds != 0 && (rule.IntervalSeconds < MinIntervalSeconds || rule.IntervalSeconds > MaxIntervalSeconds) {
		return fmt.Errorf("alarm rule interval must be 0 for the default or between %d and %d seconds", MinIntervalSeconds, MaxIntervalSeconds)
	}
	if err := validateRecovery(rule); err != nil {
		return err
	}
	return validateReceiverNames(rule.Receiver, receivers)
}

// validateThreshold checks the threshold of a rule that has one: a number of seconds that is above 0 and at most 30
// days, or for the CONSISTENCY monitor a whole number of cycles from 1 to MaxConsistencyThreshold.
func validateThreshold(rule *corev1alpha1.AlarmRule) error {
	if rule.MonitorName == Consistency {
		if rule.Threshold < 1 || rule.Threshold > MaxConsistencyThreshold || rule.Threshold != math.Trunc(rule.Threshold) {
			return fmt.Errorf("alarm rule threshold of the CONSISTENCY monitor must be a whole number of cycles from 1 to %d", MaxConsistencyThreshold)
		}
		return nil
	}
	if math.IsNaN(rule.Threshold) || math.IsInf(rule.Threshold, 0) || rule.Threshold <= 0 || rule.Threshold > MaxThresholdSeconds {
		return fmt.Errorf("alarm rule threshold must be above 0 and at most %d seconds", MaxThresholdSeconds)
	}
	return nil
}

// validateRecovery checks what a rule says of restarting its pipeline by itself. A rule that does not
// recover by itself says nothing of it, so that a setting is never one that has no effect. NODEOFFLINE
// and CONSISTENCY are left out: restarting a pipeline does not bring back a node that is away, and does not
// mend rows that differ.
func validateRecovery(rule *corev1alpha1.AlarmRule) error {
	if !rule.AutoRecovery {
		if rule.RecoveryThreshold != 0 || rule.RecoveryLimit != 0 {
			return errors.New("alarm rule recovery settings belong to a rule with automatic recovery")
		}
		return nil
	}
	if rule.MonitorName == NodeOffline {
		return errors.New("automatic recovery does not apply to the NODEOFFLINE monitor")
	}
	if rule.MonitorName == Consistency {
		return errors.New("automatic recovery does not apply to the CONSISTENCY monitor")
	}
	if rule.RecoveryThreshold < 1 || rule.RecoveryThreshold > MaxRecoveryThreshold {
		return fmt.Errorf("alarm rule recovery threshold must be between 1 and %d", MaxRecoveryThreshold)
	}
	if rule.RecoveryLimit < 1 || rule.RecoveryLimit > MaxRecoveryLimit {
		return fmt.Errorf("alarm rule recovery limit must be between 1 and %d", MaxRecoveryLimit)
	}
	return nil
}

// validateReceiverNames checks that the receivers of a rule are receivers that exist, once each.
func validateReceiverNames(selection string, receivers []*corev1alpha1.NotificationReceiver) error {
	listed := names(selection)
	if len(listed) > MaxReceivers {
		return fmt.Errorf("alarm rule allows at most %d receivers", MaxReceivers)
	}
	seen := make(map[string]bool, len(listed))
	for _, name := range listed {
		if seen[name] {
			return errors.New("alarm rule receivers must be named once")
		}
		seen[name] = true
		exists := false
		for _, receiver := range receivers {
			if receiver.Name == name {
				exists = true
			}
		}
		if !exists {
			return errors.New("alarm rule names a notification receiver that does not exist")
		}
	}
	return nil
}
