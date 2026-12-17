package node

import (
	"errors"
	"fmt"
	"hash/fnv"
	"slices"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/store"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	// stageBucketCount fixes the number of stage index documents. A stage index
	// mutation rewrites only the bucket(s) of the affected keys.
	stageBucketCount = 64
	historyDocKey    = "node/history"
)

// loadSplitState restores Stages and History from their dedicated documents.
func (n *runtimeOwner) loadSplitState() error {
	n.state.Stages = make(map[string]journal.Record)
	for bucket := range stageBucketCount {
		var entries map[string]journal.Record
		if _, err := n.store.Load(stageBucketKey(bucket), &entries); err != nil {
			return err
		}
		for key, record := range entries {
			if stageBucket(key) != bucket {
				return errors.New("persisted stage journal index is in the wrong bucket")
			}
			n.state.Stages[key] = record
		}
	}
	var history map[uint64]*runtimev1alpha1.RuntimeConfig
	if _, err := n.store.Load(historyDocKey, &history); err != nil {
		return err
	}
	n.state.History = history
	return nil
}

// persistState writes the owner state. Stores that can commit several documents
// atomically get the split layout, in which only changed stage buckets and
// history are rewritten; other stores keep the single inline snapshot. extra
// items commit in the same transaction and need a Transactor store.
func (n *runtimeOwner) persistState(extra ...store.Item) error {
	transactor, ok := n.store.(store.Transactor)
	if !ok {
		if len(extra) > 0 {
			return errors.New("state store cannot commit additional items atomically")
		}
		return n.store.Save("node", nodeSnapshot{state: n.state})
	}
	docs, inline, batchItems, err := n.dirtyBatchDocs()
	if err != nil {
		return err
	}
	items := []store.Item{{Key: "node", Value: nodeSnapshot{state: n.state, docs: docs, inline: inline}}}
	items = append(items, batchItems...)
	items = append(items, n.dirtyStageItems()...)
	if item, dirty := n.dirtyHistoryItem(); dirty {
		items = append(items, item)
	}
	items = append(items, extra...)
	if err := transactor.Apply(items); err != nil {
		return err
	}
	n.docsPersisted = true
	return nil
}

// dirtyStageItems returns one item per stage bucket that differs from the last
// durable state. A snapshot still in the inline layout rewrites every bucket.
func (n *runtimeOwner) dirtyStageItems() []store.Item {
	force := !n.docsPersisted
	dirty := make(map[int]bool)
	for key, record := range n.state.Stages {
		if previous, exists := n.persisted.Stages[key]; force || !exists || !sameStageIndex(previous, record) {
			dirty[stageBucket(key)] = true
		}
	}
	if !force {
		for key := range n.persisted.Stages {
			if _, exists := n.state.Stages[key]; !exists {
				dirty[stageBucket(key)] = true
			}
		}
	}
	if len(dirty) == 0 {
		return nil
	}
	buckets := make(map[int]map[string]journal.Record, len(dirty))
	for bucket := range dirty {
		buckets[bucket] = make(map[string]journal.Record)
	}
	for key, record := range n.state.Stages {
		if entries, exists := buckets[stageBucket(key)]; exists {
			entries[key] = record
		}
	}
	items := make([]store.Item, 0, len(buckets))
	for bucket := range stageBucketCount {
		entries, exists := buckets[bucket]
		switch {
		case !exists:
		case len(entries) > 0:
			items = append(items, store.Item{Key: stageBucketKey(bucket), Value: entries})
		case !force:
			items = append(items, store.Item{Key: stageBucketKey(bucket), Delete: true})
		}
	}
	return items
}

func (n *runtimeOwner) dirtyHistoryItem() (store.Item, bool) {
	item := store.Item{Key: historyDocKey, Value: n.state.History}
	if !n.docsPersisted {
		return item, len(n.state.History) > 0
	}
	if len(n.state.History) != len(n.persisted.History) {
		return item, true
	}
	for revision, config := range n.state.History {
		previous, exists := n.persisted.History[revision]
		if !exists || (previous != config && !proto.Equal(previous, config)) {
			return item, true
		}
	}
	return item, false
}

// sameStageIndex compares lightweight index entries. Entries carrying inline
// jobs never occur in durable indexes, so they are always treated as changed.
func sameStageIndex(a, b journal.Record) bool {
	return len(a.Jobs) == 0 && len(b.Jobs) == 0 && a.At.Equal(b.At) && a.Evict == b.Evict && a.Size == b.Size && slices.Equal(a.EvictMore, b.EvictMore)
}

func stageBucket(key string) int {
	sum := fnv.New32a()
	_, _ = sum.Write([]byte(key))
	return int(sum.Sum32() % stageBucketCount)
}

func stageBucketKey(bucket int) string { return fmt.Sprintf("node/stages/%02d", bucket) }
