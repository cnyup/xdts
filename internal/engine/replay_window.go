package engine

import (
	"errors"

	"github.com/go-mysql-org/go-mysql/mysql"

	"xdts.io/mysql/internal/iproto"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

// errReplayWindowImage rejects a replay window over a source whose binlog row
// image is not FULL: a rewritten update needs the complete after-image.
var errReplayWindowImage = errors.New("segmented full sync requires source binlog_row_image FULL")

// SetReplayWindow rewrites updates through the high GTID of a segmented scan as full
// after-image inserts. A primary-key change also emits a delete for the old key. An empty high
// disables rewriting.
func (e *Engine) SetReplayWindow(high string) error {
	if high == "" {
		e.replayHigh = ""
		return nil
	}
	if _, err := mysql.ParseGTIDSet("mysql", high); err != nil {
		return errors.New("invalid replay window gtid")
	}
	e.replayHigh = high
	return nil
}

// replayWindow tracks whether the committed transaction being flushed lies in
// the window. It is owned by one runSource call.
type replayWindow struct {
	high mysql.GTIDSet
	open bool
}

// advance records the executed set after a committed transaction and closes the
// window once it covers high. The transaction that completes high is itself
// still inside the window, so callers rewrite before they advance.
func (w *replayWindow) advance(executed string) {
	if w == nil || executed == "" {
		return
	}
	set, err := mysql.ParseGTIDSet("mysql", executed)
	w.open = err != nil || !set.Contain(w.high)
}

// active reports whether the next flushed transaction is inside the window.
func (w *replayWindow) active() bool { return w != nil && w.open }

// rewriteReplayEvents rewrites the updates of one source transaction for replay.
// Under MEDIA, inserts and rewritten updates keep the captured image through
// Extract. Deletes, DDL and updates of keyless tables pass through.
func rewriteReplayEvents(events []*datav1alpha1.RowEvent, media bool) []*datav1alpha1.RowEvent {
	rewritten := make([]*datav1alpha1.RowEvent, 0, len(events))
	for _, event := range events {
		if media && event.Kind == "insert" {
			event.Consistency = "BASE"
		}
		if event.Kind != "update" || len(event.Keys) == 0 {
			rewritten = append(rewritten, event)
			continue
		}
		if primaryKeyChanged(event) {
			removed := iproto.CloneMessage(event)
			removed.Kind, removed.After, removed.UpdatedColumns = "delete", nil, nil
			rewritten = append(rewritten, removed)
		}
		inserted := event
		inserted.Kind, inserted.Before, inserted.UpdatedColumns = "insert", nil, nil
		if media {
			inserted.Consistency = "BASE"
		}
		rewritten = append(rewritten, inserted)
	}
	return rewritten
}

// newReplayWindow opens a window unless the stream already starts at or past
// high. A start without a GTID set cannot prove that, so the window opens.
func newReplayWindow(high, start string) (*replayWindow, error) {
	if high == "" {
		return nil, nil
	}
	set, err := mysql.ParseGTIDSet("mysql", high)
	if err != nil {
		return nil, errors.New("invalid replay window gtid")
	}
	window := &replayWindow{high: set, open: true}
	window.advance(start)
	return window, nil
}
