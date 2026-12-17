package node

import "time"

// sourceRestartCap is the longest a source worker that keeps failing waits between two
// starts, and the length of a run that is not a failure in a row. A failure that does not
// clear by itself, a transaction that is larger than a batch can be among them, would
// otherwise start the worker again on every tick: each start claims the pipeline again,
// publishes the claim, waits for its answer and reports the failure, to end in the same
// failure.
const sourceRestartCap = time.Minute

// sourceRestarts tracks consecutive failures per pipeline and delays restarts. A sufficiently
// long run resets the backoff.
type sourceRestarts struct {
	pipelines map[string]*sourceRestart
}

type sourceRestart struct {
	// failures counts the failures that each came shortly after a start.
	failures int
	// wait is the number of ticks to let pass before the worker is started again.
	wait int
}

// exited notes that the source worker of the pipeline stopped, after it had run for ran.
// window is the length of a run that is no failure in a row, and longest the cap on the
// wait, in ticks. It returns how many failures in a row there have been and how many ticks
// the next start waits for.
func (r *sourceRestarts) exited(id string, failed bool, ran, window time.Duration, longest int) (failures, wait int) {
	if !failed {
		delete(r.pipelines, id)
		return 0, 0
	}
	if r.pipelines == nil {
		r.pipelines = make(map[string]*sourceRestart)
	}
	entry := r.pipelines[id]
	if entry == nil {
		entry = &sourceRestart{}
		r.pipelines[id] = entry
	}
	if ran >= window {
		entry.failures = 0
	}
	entry.failures = min(entry.failures+1, 32)
	// The first failure waits for nothing, the second for one tick, the third for three.
	entry.wait = min(longest, 1<<min(entry.failures-1, 30)-1)
	return entry.failures, entry.wait
}

// due reports whether a worker that stopped may be started on this tick. It is called
// once per tick, and uses up a tick of the wait.
func (r *sourceRestarts) due(id string) bool {
	entry := r.pipelines[id]
	if entry == nil {
		return true
	}
	if entry.wait > 0 {
		entry.wait--
		return false
	}
	return true
}

// forget drops what is known of the pipeline, for a start that is not a restart: a new
// configuration, or a command to restart it.
func (r *sourceRestarts) forget(id string) { delete(r.pipelines, id) }

// restartCap is the cap on the wait of a source worker, in ticks.
func (n *runtimeOwner) restartCap() int {
	return max(1, int(sourceRestartCap/n.config.HeartbeatIntervalDuration()))
}
