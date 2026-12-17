package alarm

import (
	"maps"
	"time"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Recovery is what is kept of one rule that restarts its pipeline by itself, between the times that the
// Manager looks at the rule.
type Recovery struct {
	// Detections is how many times the condition was found to hold since the run began, or since the last
	// time the pipeline was restarted.
	Detections int
	// Restarts is how many times the pipeline was restarted in the run.
	Restarts int
	// RetryAt is the time before which nothing is counted. A pipeline that was restarted is left until it has
	// had time to come back, and one that could not be restarted is not tried again before the rule would
	// say as much again.
	RetryAt time.Time
	// DetectedAt is when the condition was last found to hold. An EXCEPTION rule forgets what it counted
	// when this is older than RunWindow.
	DetectedAt time.Time
	// Exhausted says that the rule has restarted the pipeline as often as it may, and has said so.
	Exhausted bool
}

// Restart is what a rule that recovers its pipeline by itself asks of the Manager: to restart the pipeline,
// or, when it may not restart it again, to say so.
type Restart struct {
	Rule     *corev1alpha1.AlarmRule
	Pipeline *corev1alpha1.Pipeline
	// Attempt is the number that this restart has in the run, 1 for the first. For the news that the limit
	// is reached it is the number of restarts that were made.
	Attempt int
	// Exhausted is true when there is nothing to restart: the rule has restarted the pipeline as often as
	// it may, and the Manager is to say that it will not do so again.
	Exhausted bool
	// Value and Text say what was found, as the notice of the rule does.
	Value float64
	Text  string
	At    time.Time
}

// Recoveries holds what the rules that restart their pipeline by themselves have counted. It is kept in
// memory by the owner of the Manager state, who is the only one to use it: a Manager that starts, or takes
// over from another, counts afresh. That can delay a restart, and cannot cause one that no rule called for.
// The zero value is ready to use.
type Recoveries struct {
	states map[string]Recovery
}

// Evaluate counts the rules that recover their pipeline by themselves, besides those of the EXCEPTION
// monitor, which look at what is reported, and returns what they ask for at now. A condition that holds
// is counted once for each time it is evaluated, EvaluationInterval apart, and a run ends when it does not
// hold. A rule that has been turned off, or has stopped recovering by itself, or is gone, forgets its run.
//
// The caller says how each restart went with Done.
func (r *Recoveries) Evaluate(e *Engine, snapshot *runtimev1alpha1.Snapshot, now time.Time) []*Restart {
	recovering := make(map[string]bool, len(r.states))
	for _, rule := range snapshot.AlarmRules {
		if rule.AutoRecovery && rule.Enabled {
			recovering[rule.Id] = true
		}
	}
	for id := range r.states {
		if !recovering[id] {
			delete(r.states, id)
		}
	}
	if len(recovering) == 0 {
		return nil
	}
	v := newView(snapshot, now)
	var restarts []*Restart
	for _, rule := range snapshot.AlarmRules {
		if !recovering[rule.Id] || rule.MonitorName == Exception {
			continue
		}
		pipeline := v.pipelines[rule.PipelineId]
		if pipeline == nil || !e.active(rule, now) {
			delete(r.states, rule.Id)
			continue
		}
		found := v.find(rule, pipeline)
		switch {
		case !found.known:
			continue
		case !found.active:
			delete(r.states, rule.Id)
			continue
		}
		if restart := r.detect(rule, pipeline, r.states[rule.Id], found.value, found.text, now); restart != nil {
			restarts = append(restarts, restart)
		}
	}
	return restarts
}

// Exception counts the EXCEPTION rules of a pipeline that recover it by themselves, for an error that a
// node reported, and returns what they ask for at now. Each error that a rule looks for is counted, whether
// or not the rule says anything of it, and a run of errors ends when none has come for RunWindow.
//
// The caller says how each restart went with Done.
func (r *Recoveries) Exception(e *Engine, snapshot *runtimev1alpha1.Snapshot, pipelineID, text string, now time.Time) []*Restart {
	var pipeline *corev1alpha1.Pipeline
	var restarts []*Restart
	for _, rule := range snapshot.AlarmRules {
		if !rule.AutoRecovery || rule.MonitorName != Exception || rule.PipelineId != pipelineID || !e.active(rule, now) {
			continue
		}
		words, err := ParseKeywords(rule.Match)
		if err != nil || !Matches(words, text) {
			continue
		}
		if pipeline == nil {
			for _, candidate := range snapshot.Pipelines {
				if candidate.Id == pipelineID {
					pipeline = candidate
				}
			}
			if pipeline == nil {
				return nil
			}
		}
		state := r.states[rule.Id]
		if !state.DetectedAt.IsZero() && now.Sub(state.DetectedAt) > RunWindow {
			state = Recovery{}
		}
		if restart := r.detect(rule, pipeline, state, 0, text, now); restart != nil {
			restarts = append(restarts, restart)
		}
	}
	return restarts
}

// detect counts one time that the condition of a rule holds, against the state that its run has, and
// returns what that calls for. A pipeline that was restarted lately is left to come back first: what is
// found while it starts is not counted.
func (r *Recoveries) detect(rule *corev1alpha1.AlarmRule, pipeline *corev1alpha1.Pipeline, state Recovery, value float64, text string, now time.Time) *Restart {
	// A time that is further ahead than any wait that the rule is given is one that a clock set back left.
	if wait := state.RetryAt.Sub(now); wait > 0 && wait <= max(RecoveryGrace, interval(rule)) {
		r.set(rule.Id, state)
		return nil
	}
	state.Detections++
	state.DetectedAt = now
	restart := &Restart{Rule: rule, Pipeline: pipeline, Attempt: state.Restarts + 1, Value: value, Text: text, At: now}
	switch {
	case state.Detections < int(rule.RecoveryThreshold):
		restart = nil
	case state.Restarts >= int(rule.RecoveryLimit):
		if state.Exhausted {
			restart = nil
			break
		}
		state.Exhausted = true
		restart.Exhausted, restart.Attempt = true, state.Restarts
	}
	r.set(rule.Id, state)
	return restart
}

// Done tells what became of a restart that a rule asked for: whether the pipeline was restarted or could not
// be. Either way the rule starts counting afresh. After a restart it waits for the pipeline to come back, for
// RecoveryGrace; after one that could not be made it waits for the interval of the rule, which is how often it
// says the same thing again. Only a restart that was made is one of those that its limit is for.
func (r *Recoveries) Done(restart *Restart, restarted bool, now time.Time) {
	if restart.Exhausted {
		return
	}
	state, found := r.states[restart.Rule.Id]
	if !found {
		return
	}
	state.Detections = 0
	if restarted {
		state.Restarts++
		state.RetryAt = now.Add(RecoveryGrace)
	} else {
		state.RetryAt = now.Add(interval(restart.Rule))
	}
	r.states[restart.Rule.Id] = state
}

func (r *Recoveries) set(id string, state Recovery) {
	if r.states == nil {
		r.states = make(map[string]Recovery)
	}
	r.states[id] = state
}

// Clone returns an independent copy of what has been counted, for an owner that has to put it back when
// the state that it was changed along with is not kept.
func (r *Recoveries) Clone() Recoveries {
	return Recoveries{states: maps.Clone(r.states)}
}
