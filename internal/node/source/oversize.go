package source

import (
	"strconv"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

// oversizeBatchError says that a batch of the source is larger than a message can be, and
// where the batch ends. A source transaction is never split across batches, so a transaction
// of this size fails the same way each time the source starts and reads it. The batch ends
// where its last transaction does: the position that a pipeline is reset to, by those who
// decide that the rows may be left out of the target, to read on after it.
type oversizeBatchError struct {
	events int
	end    string
	// skippable is set for the batch of a binlog, which a pipeline can be reset past.
	skippable bool
	err       error
}

// Error describes the batch and its limit; it holds none of its rows.
func (e *oversizeBatchError) Error() string {
	message := "source batch of " + strconv.Itoa(e.events) + " events ending at " + e.end + " cannot be sent: " + e.err.Error()
	if e.skippable {
		message += "; to skip its transaction, stop the channel and reset the position of the pipeline to that end, which leaves its rows out of the target"
	}
	return message
}

// Unwrap keeps the batch recognizable as one that is too large.
func (e *oversizeBatchError) Unwrap() error { return e.err }

func newOversizeBatchError(batch *datav1alpha1.DataBatch, err error) error {
	end := "an unknown position"
	if file := batch.GetPosition().GetFile(); file != "" {
		end = file + ":" + strconv.FormatUint(uint64(batch.Position.GetOffset()), 10)
	}
	return &oversizeBatchError{events: len(batch.Events), end: end, skippable: batch.FullSyncId == "", err: err}
}
