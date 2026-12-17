package node

import (
	"log/slog"
	"time"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// reportFailureLogInterval is the least time between two lines that say that the reports of one
// kind could not be kept. While the outbox is full or the store fails, every report fails, and the
// log is not to be filled with a line for each.
const reportFailureLogInterval = time.Minute

// reportFailure accumulates unreported failures of one report kind.
type reportFailure struct {
	count    int
	loggedAt time.Time
}

// noteReportFailure counts lost reports by kind and rate-limits warnings. The independent log
// collector prevents a failed report from recursively creating new reports.
func (n *runtimeOwner) noteReportFailure(kind, pipeline string, err error) {
	if n.reportFailures == nil {
		n.reportFailures = make(map[string]*reportFailure)
	}
	failure := n.reportFailures[kind]
	if failure == nil {
		failure = &reportFailure{}
		n.reportFailures[kind] = failure
	}
	failure.count++
	now := time.Now()
	if now.Sub(failure.loggedAt) < reportFailureLogInterval {
		return
	}
	slog.Warn("node report not kept", slog.String("kind", kind), slog.String("pipeline_id", pipeline), slog.Any("error", err), slog.Int("count", failure.count))
	failure.count, failure.loggedAt = 0, now
}

// logCommandNotKept says that the completion of a command could not be saved, and so was not
// reported: the Manager has no acknowledgement of the command. The submitters of the completion
// do not look at the result of the request, so nothing else says so.
func logCommandNotKept(command *runtimev1alpha1.Command, err error) {
	slog.Warn("node command completion not kept", slog.String("command_id", command.Id), slog.String("action", command.Action), slog.String("status", command.Status), slog.Any("error", err))
}
