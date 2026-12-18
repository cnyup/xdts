package node

import (
	"cmp"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// replayEntry is a deferred control that is about to be replayed, with the key that it is kept under.
type replayEntry struct {
	key      string
	envelope *runtimev1alpha1.Envelope
	control  *runtimev1alpha1.PipelineControl
}

// The kinds of control, in the order that they are replayed in within one pipeline, epoch and
// generation. What establishes the state that a generation is in comes first, a claim and then the
// mirrors of the owner's state, because a commit is only taken by a node that has that state and
// is deferred again by one that has not. The commits follow, then every other kind, and a barrier
// is last: it only completes what waits for the controls that were issued before it.
const (
	replayClaim = iota
	replayState
	replayCommit
	replayOther
	replayBarrier
)

// The kinds of position, in the order that they are ordered in. Within a pipeline the positions are
// of one kind, but for the first control, which has none yet.
const (
	replayNoPosition = iota
	replayFilePosition
	replayGTIDPosition
)

// replayPosition represents a control's source position for deterministic replay.
type replayPosition struct {
	kind   int
	name   string // file: the name of the binlog without the number that ends it
	number int    // file: that number
	offset uint32 // file: the offset in the binlog
	count  uint64 // GTIDs: the number of transactions in the set
}

func (p replayPosition) compare(other replayPosition) int {
	return cmp.Or(
		cmp.Compare(p.kind, other.kind),
		strings.Compare(p.name, other.name),
		cmp.Compare(p.number, other.number),
		cmp.Compare(p.offset, other.offset),
		cmp.Compare(p.count, other.count),
	)
}

// compare orders deferred controls by pipeline, epoch, generation, kind and source position.
// The storage key breaks ties so replay is deterministic across restarts.
func (a replayEntry) compare(b replayEntry) int {
	x, y := a.control, b.control
	if c := strings.Compare(x.GetPipelineId(), y.GetPipelineId()); c != 0 {
		return c
	}
	if c := cmp.Compare(x.GetEpoch(), y.GetEpoch()); c != 0 {
		return c
	}
	if c := cmp.Compare(x.GetGeneration(), y.GetGeneration()); c != 0 {
		return c
	}
	if c := cmp.Compare(replayRank(x.GetKind()), replayRank(y.GetKind())); c != 0 {
		return c
	}
	// Only the kinds that are not named above are of one rank and differ here.
	if c := strings.Compare(x.GetKind(), y.GetKind()); c != 0 {
		return c
	}
	if c := cmp.Compare(x.GetWindowSequence(), y.GetWindowSequence()); c != 0 {
		return c
	}
	if c := newReplayPosition(x.GetPosition()).compare(newReplayPosition(y.GetPosition())); c != 0 {
		return c
	}
	return strings.Compare(a.key, b.key)
}

// transactionsIn is the number of transactions in a set of GTIDs, which does not overflow for any
// set that can be written.
func transactionsIn(set *mysql.MysqlGTIDSet) uint64 {
	var total uint64
	for _, tags := range *set {
		for _, intervals := range tags {
			for _, interval := range intervals {
				count := uint64(interval.Stop - interval.Start)
				if total > math.MaxUint64-count {
					return math.MaxUint64
				}
				total += count
			}
		}
	}
	return total
}

// splitBinlogName splits the name of a binlog file at the number that ends it, as the MySQL library
// does for the files that it compares. A name that does not end in a number is the base of its own
// at number zero, where the library panics: a control that is deferred has not been authenticated,
// and a position that is compared live is one that an operator wrote or a peer sent, so what is in
// either must not be able to stop the node.
func splitBinlogName(name string) (string, int) {
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		if number, err := strconv.Atoi(name[i+1:]); err == nil {
			return name[:i], number
		}
	}
	return name, 0
}

func replayRank(kind string) int {
	switch kind {
	case "CLAIM":
		return replayClaim
	case "STATE":
		return replayState
	case "COMMIT":
		return replayCommit
	case "BARRIER":
		return replayBarrier
	}
	return replayOther
}

// sortReplayEntries puts the deferred controls in the order that they are replayed in. They are
// kept in a map, so the order that they come in differs from one run to the next, and the order
// that they are replayed in must not: a commit that is replayed before the one that precedes it is
// refused, and it is no longer deferred, so it is not replayed again.
func sortReplayEntries(entries []replayEntry) {
	slices.SortFunc(entries, replayEntry.compare)
}

// newReplayPosition is the position of a control. As it is for the comparison of the positions of
// the mirror, the GTIDs of a position decide it before its file and offset do. A position that
// has none, or whose GTIDs are not a set, is ordered as no position at all.
func newReplayPosition(position *corev1alpha1.Position) replayPosition {
	if text := position.GetGtid(); text != "" {
		parsed, err := mysql.ParseGTIDSet(mysql.MySQLFlavor, text)
		if set, ok := parsed.(*mysql.MysqlGTIDSet); err == nil && ok {
			return replayPosition{kind: replayGTIDPosition, count: transactionsIn(set)}
		}
		return replayPosition{kind: replayNoPosition}
	}
	if file := position.GetFile(); file != "" {
		name, number := splitBinlogName(file)
		return replayPosition{kind: replayFilePosition, name: name, number: number, offset: position.GetOffset()}
	}
	return replayPosition{kind: replayNoPosition}
}
