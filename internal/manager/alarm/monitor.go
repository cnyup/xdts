package alarm

import "time"

// The monitors that an alarm rule can name. The first five are the names that Otter gives its
// monitors, with the meaning that the Manager can give them; NODEOFFLINE takes the place of the
// runtime monitor of nodes that Otter runs without a rule, and CONSISTENCY is the one that the consistency
// checks of the Manager call for.
const (
	// DelayTime fires when the delay of the batches that were loaded lately reaches the threshold, in seconds.
	DelayTime = "DELAYTIME"
	// PipelineTimeout fires when the position that the load stage has committed has not moved for the
	// threshold, in seconds.
	PipelineTimeout = "PIPELINETIMEOUT"
	// PositionTimeout fires when the position that the select stage reads at has not moved for the
	// threshold, in seconds.
	PositionTimeout = "POSITIONTIMEOUT"
	// ProcessTimeout fires when a stage of a batch that was reported lately took the threshold, in
	// seconds, or longer.
	ProcessTimeout = "PROCESSTIMEOUT"
	// NodeOffline fires when a node of the pipeline has been away for the threshold, in seconds.
	NodeOffline = "NODEOFFLINE"
	// Exception fires when the text of an error that a node reports holds one of the keywords of the rule.
	Exception = "EXCEPTION"
	// Consistency fires when a check of the pipeline that is enabled has found a difference, or has failed, in as
	// many cycles in a row as the threshold says, which is a number of cycles and not of seconds.
	Consistency = "CONSISTENCY"
)

const (
	// DefaultInterval is how long a rule that gives none waits before it says the same thing again.
	DefaultInterval = 30 * time.Minute
	// MinIntervalSeconds and MaxIntervalSeconds bound the interval of a rule that gives one.
	MinIntervalSeconds = 30
	MaxIntervalSeconds = 7 * 24 * 3600
	// MaxThresholdSeconds is the longest threshold of a rule, 30 days.
	MaxThresholdSeconds = 30 * 24 * 3600
	// DefaultConsistencyThreshold is the threshold, in cycles, of a CONSISTENCY rule that says none: a difference is
	// not found by a cycle until its recheck has seen it again, so one cycle of it is a difference that is confirmed.
	// MaxConsistencyThreshold is the most cycles in a row that a rule can wait for.
	DefaultConsistencyThreshold = 1
	MaxConsistencyThreshold     = 100
	// MaxReceivers is how many receivers one rule can name.
	MaxReceivers = 16
	// MaxKeywords and MaxKeywordBytes bound the keywords of an EXCEPTION rule.
	MaxKeywords     = 32
	MaxKeywordBytes = 128
	// MaxPeriods is how many periods of the day one rule can name.
	MaxPeriods = 8
	// MaxNameBytes and MaxDescriptionBytes bound the text of a rule.
	MaxNameBytes        = 128
	MaxDescriptionBytes = 1024
)

const (
	// EvaluationInterval is how often the Manager evaluates the rules that look at the state. A rule that
	// recovers its pipeline by itself counts the time that its condition holds in these.
	EvaluationInterval = 10 * time.Second
	// DefaultRecoveryThreshold and DefaultRecoveryLimit are what a rule that recovers by itself and says
	// nothing of them gets. MaxRecoveryThreshold and MaxRecoveryLimit bound what it can say.
	DefaultRecoveryThreshold = 3
	MaxRecoveryThreshold     = 100
	DefaultRecoveryLimit     = 3
	MaxRecoveryLimit         = 20
	// RecoveryGrace is how long a pipeline that was restarted is left to come back before its rule counts
	// again: a condition that is found while it starts is not one that the restart did not mend.
	RecoveryGrace = 2 * time.Minute
	// RunWindow is how long an EXCEPTION rule that recovers by itself can go without a matching error
	// before the errors that it counted are forgotten, and the next one begins a run.
	RunWindow = time.Hour
)

// Known reports whether name is a monitor.
func Known(name string) bool {
	switch name {
	case DelayTime, PipelineTimeout, PositionTimeout, ProcessTimeout, NodeOffline, Exception, Consistency:
		return true
	}
	return false
}

// Thresholded reports whether the monitor takes a threshold: a number of seconds, or for CONSISTENCY a number of
// cycles. The one that does not looks for keywords instead.
func Thresholded(name string) bool { return Known(name) && name != Exception }
