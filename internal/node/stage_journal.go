package node

import (
	"errors"
	"log/slog"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/store"
)

// The journal replays committed outputs when a stage receives a duplicate.
// Limit both the record count and total body size. Each admission evicts a
// bounded number of old records to keep the owner responsive.
const (
	stageJournalLimit       = 4096
	stageJournalBytes int64 = 256 << 20
	// stageEvictionsPerAdmission bounds how many records one admission displaces. Deleting a record
	// costs a few writes to the database, and the owner does nothing else meanwhile.
	stageEvictionsPerAdmission = 64
)

// cleanupStageEvictions retries physical reclamation after its index commit.
// Persisting the victims in a small index entry makes failures/crashes retryable.
func (n *runtimeOwner) cleanupStageEvictions() error {
	cleared := make([]string, 0)
	for key, index := range n.state.Stages {
		displaced := index.Displaced()
		if len(displaced) == 0 {
			continue
		}
		for _, victim := range displaced {
			if !journal.ValidKey(victim) {
				return errors.New("invalid stage journal eviction key")
			}
			if _, active := n.state.Stages[victim]; active {
				return errors.New("stage journal eviction references active index")
			}
		}
		for _, victim := range displaced {
			if err := n.journal.Delete(victim); err != nil {
				return err
			}
		}
		cleared = append(cleared, key)
	}
	for _, key := range cleared {
		index := n.state.Stages[key]
		index.Evict, index.EvictMore = "", nil
		n.state.Stages[key] = index
	}
	if len(cleared) > 0 {
		return n.save()
	}
	return nil
}

func (n *runtimeOwner) persistStageIndex(key string, record journal.Record) error {
	if err := n.cleanupStageEvictions(); err != nil {
		return err
	}
	if !n.admitStageIndex(key, record) {
		return nil
	}
	if err := n.save(); err != nil {
		return err
	}
	return n.cleanupStageEvictions()
}

// admitStageIndex records key in the in-memory stage index, with the size of the bodies of record,
// and displaces the oldest entries until the index is within its limits again. It reports whether
// the index changed and still needs a save.
func (n *runtimeOwner) admitStageIndex(key string, record journal.Record) bool {
	if n.state.Stages == nil {
		n.state.Stages = make(map[string]journal.Record)
	}
	if _, exists := n.state.Stages[key]; exists {
		return false
	}
	size := record.BodyBytes()
	index := journal.Record{At: record.At, Size: size}
	pinned := n.pinnedStageKeys()
	budgetSize := size
	if _, exists := pinned[key]; exists {
		budgetSize = 0
	}
	if victims := n.displaceOldestStages(budgetSize, pinned); len(victims) > 0 {
		index.Evict, index.EvictMore = victims[0], victims[1:]
		slog.Debug("stage journal records displaced",
			slog.Int("count", len(victims)), slog.Int("records", len(n.state.Stages)+1),
			slog.Int64("bytes", n.stageIndexBytes(pinned)+budgetSize), slog.Int64("budget_bytes", stageJournalBytes))
	}
	n.state.Stages[key] = index
	return true
}

func (n *runtimeOwner) pinnedStageKeys() map[string]struct{} {
	if len(n.state.OrderedReady) == 0 {
		return nil
	}
	pinned := make(map[string]struct{})
	for _, entries := range n.state.OrderedReady {
		for _, entry := range entries {
			pinned[entry.StageKey] = struct{}{}
		}
	}
	return pinned
}

// stageIndexBytes is the total size of evictable journal bodies.
func (n *runtimeOwner) stageIndexBytes(pinned map[string]struct{}) int64 {
	var total int64
	for key, index := range n.state.Stages {
		if _, exists := pinned[key]; exists {
			continue
		}
		total += index.Size
	}
	return total
}

// displaceOldestStages takes the oldest entries out of the index until one more entry, with
// bodies of size bytes, fits within the limits of the journal, or the admission has displaced as
// many as it may. It returns their keys, oldest first. Their bodies are still in the store: the
// caller names the keys in the entry it admits, which is what reclaims them.
func (n *runtimeOwner) displaceOldestStages(size int64, pinned map[string]struct{}) []string {
	budget := stageJournalBytes
	total := n.stageIndexBytes(pinned)
	var victims []string
	for len(n.state.Stages) >= stageJournalLimit || total+size > budget {
		if len(victims) == stageEvictionsPerAdmission {
			break
		}
		key, found := n.oldestStage(pinned)
		if !found {
			break
		}
		total -= n.state.Stages[key].Size
		delete(n.state.Stages, key)
		victims = append(victims, key)
	}
	return victims
}

// oldestStage is the key of the entry that was committed first, and of those that were committed
// together the one that sorts first. It looks at every entry, which is what the one record that
// most admissions displace costs, and what a few more cost the admissions that trim a journal.
func (n *runtimeOwner) oldestStage(pinned map[string]struct{}) (key string, found bool) {
	var oldest time.Time
	for candidate, index := range n.state.Stages {
		if _, exists := pinned[candidate]; exists {
			continue
		}
		if !found || index.At.Before(oldest) || index.At.Equal(oldest) && candidate < key {
			key, oldest, found = candidate, index.At, true
		}
	}
	return key, found
}

// commitStageWithTelemetry saves output, counters and index atomically. It returns
// handled=false for stores without transactions or when an earlier counter reservation
// requires the stepwise path.
func (n *runtimeOwner) commitStageWithTelemetry(request requestMessage, ready *OrderedReadyBatch) (record journal.Record, handled bool, err error) {
	key := request.stageKey
	if _, ok := n.store.(store.Transactor); !ok || !journal.ValidKey(key) {
		return journal.Record{}, false, nil
	}
	if _, reserved := n.state.MetricReservations[key]; reserved {
		return journal.Record{}, false, nil
	}
	if err := n.cleanupStageEvictions(); err != nil {
		return journal.Record{}, true, err
	}
	if _, exists := n.state.Stages[key]; exists {
		return journal.Record{}, false, nil
	}
	metric, err := n.nextMetricSnapshot(request.metric)
	if err != nil {
		return journal.Record{}, true, err
	}
	stream := metricStreamKey(metric.PipelineId, metric.Stage)
	previous, hadPrevious := n.state.MetricStreams[stream]
	restore := func() {
		if hadPrevious {
			n.state.MetricStreams[stream] = previous
		} else {
			delete(n.state.MetricStreams, stream)
		}
	}
	n.state.MetricStreams[stream] = iproto.CloneMessage(metric)
	record, err = n.appendTelemetryJobs(request.stageRecord, metric, request.status)
	if err != nil {
		restore()
		return journal.Record{}, true, err
	}
	saved, items, found, err := n.journal.Prepare(key, record)
	if err != nil || found {
		restore()
		// A committed record without an index entry is left to the stepwise path.
		return saved, err != nil, err
	}
	if ready != nil {
		n.pinOrderedReady(request.batch, *ready)
	}
	n.admitStageIndex(key, saved)
	if err := n.saveWith(items...); err != nil {
		// saveWith restored the durable state, MetricStreams and index included.
		return journal.Record{}, true, err
	}
	if ready != nil {
		n.notifyOrderedLoad(request.batch.PipelineId)
	}
	if err := n.cleanupStageEvictions(); err != nil {
		return journal.Record{}, true, err
	}
	return saved, true, nil
}

func (n *runtimeOwner) lookupStageJournal(key string) (journal.Record, error) {
	if !journal.ValidKey(key) {
		return journal.Record{}, errors.New("invalid stage journal key")
	}
	if err := n.cleanupStageEvictions(); err != nil {
		return journal.Record{}, err
	}
	record, found, err := n.journal.Read(key)
	if err != nil {
		return journal.Record{}, err
	}
	if !found {
		if _, exists := n.state.Stages[key]; exists {
			return journal.Record{}, errors.New("indexed stage journal record is missing")
		}
	}
	if !found {
		return journal.Record{}, nil
	}
	if err := n.persistStageIndex(key, record); err != nil {
		return journal.Record{}, err
	}
	if _, exists := n.state.MetricReservations[key]; exists {
		delete(n.state.MetricReservations, key)
		if err := n.save(); err != nil {
			return journal.Record{}, err
		}
	}
	return record, nil
}

func (n *runtimeOwner) saveStageJournal(key string, record journal.Record) (journal.Record, error) {
	if !journal.ValidKey(key) {
		return journal.Record{}, errors.New("invalid stage journal key")
	}
	if err := n.cleanupStageEvictions(); err != nil {
		return journal.Record{}, err
	}
	if _, exists := n.state.Stages[key]; exists {
		return n.lookupStageJournal(key)
	}
	saved, err := n.journal.Write(key, record)
	if err != nil {
		return journal.Record{}, err
	}
	reserved, hadReservation := n.state.MetricReservations[key]
	delete(n.state.MetricReservations, key)
	if err := n.persistStageIndex(key, saved); err != nil {
		if hadReservation {
			n.state.MetricReservations[key] = iproto.CloneMessage(reserved)
		}
		return journal.Record{}, err
	}
	return saved, nil
}

// initializeStageJournal validates indexes and finishes interrupted evictions before workers start.
func (n *runtimeOwner) initializeStageJournal() error {
	if len(n.state.Stages) > stageJournalLimit {
		return errors.New("persisted stage journal index exceeds limit")
	}
	if err := n.validateOrderedReady(); err != nil {
		return err
	}
	changed := false
	for key, index := range n.state.Stages {
		if !journal.ValidKey(key) {
			return errors.New("invalid persisted stage journal key")
		}
		if len(index.Jobs) != 0 {
			return errors.New("persisted stage journal index contains inline outputs")
		}
		if index.Size < 0 || len(index.EvictMore) > stageJournalLimit {
			return errors.New("invalid persisted stage journal index entry")
		}
		displaced := index.Displaced()
		for _, victim := range displaced {
			if !journal.ValidKey(victim) {
				return errors.New("invalid persisted stage journal eviction key")
			}
			if _, active := n.state.Stages[victim]; active {
				return errors.New("persisted stage journal eviction references active index")
			}
		}
		for _, victim := range displaced {
			if err := n.journal.Delete(victim); err != nil {
				return err
			}
		}
		if len(displaced) > 0 {
			index.Evict, index.EvictMore = "", nil
			changed = true
		}
		n.state.Stages[key] = index
	}
	if changed {
		return n.persistState()
	}
	return nil
}
