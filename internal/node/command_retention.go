package node

import (
	"slices"
	"strings"
	"time"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// retainedCommands bounds completed results kept for deduplication and restart reporting.
// Pending commands are never evicted by this limit.
const retainedCommands = 256

// pruneCommands lets go of the oldest commands that are done, beyond retainedCommands, and
// reports whether it let go of any. A command that is not done is never let go of: it is what its
// worker, and the Manager waiting for the answer, are bound to.
func (n *runtimeOwner) pruneCommands() bool {
	kept := retainedCommands
	if n.commandLimit > 0 {
		kept = n.commandLimit
	}
	if len(n.state.Commands) <= kept {
		return false
	}
	type finished struct {
		id string
		at time.Time
	}
	var done []finished
	for id, cmd := range n.state.Commands {
		if cmd.Status == "running" {
			continue
		}
		at := metav1.Time(cmd.CompletedAt)
		if at.IsZero() {
			at = metav1.Time(cmd.At)
		}
		done = append(done, finished{id: id, at: at})
	}
	if len(done) <= kept {
		return false
	}
	// The newest come first. Commands that were done at the same moment are told apart by their
	// identifiers, so that what is kept does not depend on the order a map is read in.
	slices.SortFunc(done, func(a, b finished) int {
		if order := b.at.Compare(a.at); order != 0 {
			return order
		}
		return strings.Compare(b.id, a.id)
	})
	for _, old := range done[kept:] {
		delete(n.state.Commands, old.id)
	}
	return true
}
