package node

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/node/journal"
	"xdts.io/mysql/internal/store"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

const (
	// batchDocLayout marks a node snapshot whose in-flight batch bodies (Pending,
	// window batches, prepared bodies and large outbox jobs) live in their own
	// documents. Those bodies are written once when admitted and deleted when
	// the batch completes, so a routine owner save no longer re-encodes them.
	// Stages and History also live in separate documents.
	batchDocLayout = 2
	// outboxDocThreshold is the smallest job body stored in its own document.
	// Smaller jobs (reports, controls) change often and stay inline.
	outboxDocThreshold = 16 << 10

	pendingDocPrefix  = "node/pending/"
	windowDocPrefix   = "node/window/"
	preparedDocPrefix = "node/prepared/"
	outboxDocPrefix   = "node/outbox/"
)

// batchDocRefs is the part of the node document that references batch
// documents. Document keys are derived from the identifiers stored here.
type batchDocRefs struct {
	// Pending maps a pipeline to whether it has a batch document (false: nil batch).
	Pending map[string]bool           `json:"pending"`
	Windows map[string][]windowDocRef `json:"windows"`
	// Outbox lists the jobs stored as documents; smaller jobs stay inline in
	// the node document's own outbox field.
	Outbox []string `json:"outbox,omitempty"`
}

type windowDocRef struct {
	ID       string `json:"id,omitempty"`
	Nil      bool   `json:"nil,omitempty"`
	Prepared bool   `json:"prepared,omitempty"`
	Loading  bool   `json:"loading"`
}

// batchDocIndex lists the documents a RuntimeState needs, by document key.
type batchDocIndex struct {
	batches  map[string]*datav1alpha1.DataBatch
	prepared map[string][]byte
	jobs     map[string]journal.Publication
}

// indexBatchDocs lists the batch documents of state together with the
// references the node document must carry and the jobs it keeps inline.
// It encodes nothing.
func (state RuntimeState) indexBatchDocs() (batchDocIndex, *batchDocRefs, map[string]journal.Publication, error) {
	index := batchDocIndex{
		batches:  make(map[string]*datav1alpha1.DataBatch),
		prepared: make(map[string][]byte),
		jobs:     make(map[string]journal.Publication),
	}
	refs := &batchDocRefs{}
	if state.Pending != nil {
		refs.Pending = make(map[string]bool, len(state.Pending))
		for pipeline, batch := range state.Pending {
			refs.Pending[pipeline] = batch != nil
			if batch != nil {
				index.batches[pendingDocKey(pipeline)] = batch
			}
		}
	}
	if state.Windows != nil {
		refs.Windows = make(map[string][]windowDocRef, len(state.Windows))
		for pipeline, entries := range state.Windows {
			if entries == nil {
				refs.Windows[pipeline] = nil
				continue
			}
			list := make([]windowDocRef, len(entries))
			for i, entry := range entries {
				list[i].Loading = entry.Loading
				if entry.Batch == nil {
					list[i].Nil = true
					continue
				}
				id := entry.Batch.Id
				key := windowDocKey(pipeline, id)
				if _, duplicate := index.batches[key]; duplicate {
					return batchDocIndex{}, nil, nil, errors.New("duplicate batch in node window")
				}
				list[i].ID = id
				index.batches[key] = entry.Batch
				if len(entry.Prepared) > 0 {
					list[i].Prepared = true
					index.prepared[preparedDocKey(pipeline, id)] = entry.Prepared
				}
			}
			refs.Windows[pipeline] = list
		}
	}
	var inline map[string]journal.Publication
	if state.Outbox != nil {
		inline = make(map[string]journal.Publication, len(state.Outbox))
		for id, job := range state.Outbox {
			if externalJob(job) {
				refs.Outbox = append(refs.Outbox, id)
				index.jobs[outboxDocKey(id)] = job
				continue
			}
			inline[id] = job
		}
		slices.Sort(refs.Outbox)
	}
	return index, refs, inline, nil
}

// dirtyBatchDocs returns the references and inline jobs for the node document
// and the batch documents that differ from the last durable state. Until a
// batch-layout snapshot is durable, every document is written.
func (n *runtimeOwner) dirtyBatchDocs() (*batchDocRefs, map[string]journal.Publication, []store.Item, error) {
	current, refs, inline, err := n.state.indexBatchDocs()
	if err != nil {
		return nil, nil, nil, err
	}
	var previous batchDocIndex
	if n.docsPersisted {
		if previous, _, _, err = n.persisted.indexBatchDocs(); err != nil {
			return nil, nil, nil, err
		}
	}
	var items []store.Item
	for key, batch := range current.batches {
		// Admitted batches are immutable (see rollbackSnapshot), so the shared
		// pointer is the common, free answer; proto.Equal covers replaced batches.
		if old, exists := previous.batches[key]; exists && (old == batch || proto.Equal(old, batch)) {
			continue
		}
		body, err := encodeSnapshotBatch(batch)
		if err != nil {
			return nil, nil, nil, err
		}
		items = append(items, store.Item{Key: key, Value: body})
	}
	for key, body := range current.prepared {
		if old, exists := previous.prepared[key]; exists && bytes.Equal(old, body) {
			continue
		}
		items = append(items, store.Item{Key: key, Value: body})
	}
	for key, job := range current.jobs {
		if old, exists := previous.jobs[key]; exists && sameJob(old, job) {
			continue
		}
		items = append(items, store.Item{Key: key, Value: job})
	}
	for key := range previous.batches {
		if _, live := current.batches[key]; !live {
			items = append(items, store.Item{Key: key, Delete: true})
		}
	}
	for key := range previous.prepared {
		if _, live := current.prepared[key]; !live {
			items = append(items, store.Item{Key: key, Delete: true})
		}
	}
	for key := range previous.jobs {
		if _, live := current.jobs[key]; !live {
			items = append(items, store.Item{Key: key, Delete: true})
		}
	}
	return refs, inline, items, nil
}

// loadBatchDocs restores the batches referenced by a batch-layout snapshot.
func (n *runtimeOwner) loadBatchDocs(refs *batchDocRefs) error {
	if refs.Pending != nil {
		n.state.Pending = make(map[string]*datav1alpha1.DataBatch, len(refs.Pending))
		for pipeline, present := range refs.Pending {
			if !present {
				n.state.Pending[pipeline] = nil
				continue
			}
			batch, err := n.loadBatchDoc(pendingDocKey(pipeline))
			if err != nil {
				return err
			}
			n.state.Pending[pipeline] = batch
		}
	}
	if refs.Windows != nil {
		n.state.Windows = make(map[string][]PendingWindowBatch, len(refs.Windows))
		for pipeline, list := range refs.Windows {
			if list == nil {
				n.state.Windows[pipeline] = nil
				continue
			}
			entries := make([]PendingWindowBatch, len(list))
			for i, ref := range list {
				entries[i].Loading = ref.Loading
				if ref.Nil {
					continue
				}
				batch, err := n.loadBatchDoc(windowDocKey(pipeline, ref.ID))
				if err != nil {
					return err
				}
				if batch.Id != ref.ID {
					return errors.New("persisted window batch identity mismatch")
				}
				entries[i].Batch = batch
				if ref.Prepared {
					var body []byte
					found, err := n.store.Load(preparedDocKey(pipeline, ref.ID), &body)
					if err != nil {
						return err
					}
					if !found || len(body) == 0 {
						return errors.New("persisted prepared batch document is missing")
					}
					entries[i].Prepared = body
				}
			}
			n.state.Windows[pipeline] = entries
		}
	}
	if len(refs.Outbox) > 0 {
		if n.state.Outbox == nil {
			n.state.Outbox = make(map[string]journal.Publication, len(refs.Outbox))
		}
		for _, id := range refs.Outbox {
			var job journal.Publication
			found, err := n.store.Load(outboxDocKey(id), &job)
			if err != nil {
				return err
			}
			if !found || job.ID != id {
				return errors.New("persisted outbox job document is invalid")
			}
			if _, duplicate := n.state.Outbox[id]; duplicate {
				return errors.New("persisted outbox job is duplicated")
			}
			n.state.Outbox[id] = job
		}
	}
	return nil
}

func (n *runtimeOwner) loadBatchDoc(key string) (*datav1alpha1.DataBatch, error) {
	var body snapshotBatch
	found, err := n.store.Load(key, &body)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, errors.New("persisted batch document is missing")
	}
	batch, err := body.restore()
	if err != nil {
		return nil, err
	}
	if batch == nil {
		return nil, errors.New("persisted batch document is empty")
	}
	return batch, nil
}

func docKey(prefix string, parts ...string) string {
	sum := sha256.New()
	for _, part := range parts {
		_, _ = sum.Write([]byte(part))
		_, _ = sum.Write([]byte{0})
	}
	return prefix + hex.EncodeToString(sum.Sum(nil)[:16])
}

func pendingDocKey(pipeline string) string { return docKey(pendingDocPrefix, pipeline) }

func windowDocKey(pipeline, id string) string { return docKey(windowDocPrefix, pipeline, id) }

func preparedDocKey(pipeline, id string) string { return docKey(preparedDocPrefix, pipeline, id) }

func outboxDocKey(id string) string { return docKey(outboxDocPrefix, id) }

func externalJob(job journal.Publication) bool { return len(job.Body) >= outboxDocThreshold }

func sameJob(a, b journal.Publication) bool {
	return a.ID == b.ID && a.Route == b.Route && a.BatchID == b.BatchID && bytes.Equal(a.Body, b.Body)
}
