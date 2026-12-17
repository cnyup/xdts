package node

import (
	"log/slog"
	"sync/atomic"
	"time"
)

// logLossNoteInterval is the least time between two lines that say that log records were lost. A
// burst of logs, or a reporter that is stuck, can lose any number of records, and the line that
// says so must not be one more log for each of them.
const logLossNoteInterval = time.Minute

// logLoss counts the log records that did not reach the log collector: the mailbox was full, or
// the record was too large to be forwarded. Records are written by whichever goroutine logs, so the
// count is atomic; the collector is the only one that takes it.
type logLoss struct{ dropped atomic.Uint64 }

func (l *logLoss) drop()        { l.dropped.Add(1) }
func (l *logLoss) take() uint64 { return l.dropped.Swap(0) }

// countSkipped takes the number of log records that the reporter left out of a batch because it
// could not encode them. It says so at once, rather than at the start of the next flush: the batch
// can be the last one before the node stops.
func (l *logCollector) countSkipped(response *reportResponse) {
	if response.skipped == 0 {
		return
	}
	l.unencoded += response.skipped
	l.unencodedErr = response.skipErr
	l.noteLoss(time.Now())
}

// noteLoss says how many log records were lost since it last did, unless it did less than
// logLossNoteInterval ago; the count goes into the next line. Two kinds are told apart: the records
// that were dropped before the collector had them, and the ones that it had and could not encode.
// What is logged leaves the node as a log record of its own, which can be lost in turn; the line is
// written to the local log as well, so it is not lost with it.
func (l *logCollector) noteLoss(now time.Time) {
	if now.Sub(l.droppedNotedAt) >= logLossNoteInterval {
		if dropped := l.loss.take(); dropped > 0 {
			slog.Warn("node log records dropped", slog.Uint64("count", dropped))
			l.droppedNotedAt = now
		}
	}
	if l.unencoded > 0 && now.Sub(l.unencodedNotedAt) >= logLossNoteInterval {
		slog.Warn("node log records not encoded", slog.Int("count", l.unencoded), slog.Any("error", l.unencodedErr))
		l.unencoded, l.unencodedErr, l.unencodedNotedAt = 0, nil, now
	}
}

// reportReplayDeferred is the message of the line that the reporter logs when it cannot replay its
// reports to the Manager. That line stays local: reported, it would be one more report to replay,
// and the reports are what cannot be replayed.
func reportReplayDeferred(message string) bool { return message == "node report replay deferred" }

// reportsDropped is the message of the line that the spool of the reports logs when it is over its
// limit and drops some. That line stays local for the same reason: it would be one more report for
// a spool that has no room.
func reportsDropped(message string) bool { return message == "node reports dropped" }

// staysLocal tells the lines about the reports themselves, which are not reported.
func staysLocal(message string) bool { return reportReplayDeferred(message) || reportsDropped(message) }
