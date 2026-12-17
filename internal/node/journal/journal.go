// Package journal stores checksummed publication bodies with an atomic manifest.
package journal

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"xdts.io/mysql/internal/store"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Journal uses its store only from the caller's serialized execution context.
// It retains no mutable records or references to publication bodies.
type Journal struct {
	store store.Interface
}

// Publication is an independently owned wire message retained for replay.
// +k8s:deepcopy-gen=true
type Publication struct {
	ID      string `json:"id"`
	Route   string `json:"route"`
	Body    []byte `json:"body"`
	BatchID string `json:"batch_id,omitempty"`
}

// Record contains committed publications or a lightweight runtime index entry.
//
// Index entries store the total body size in Size and leave Jobs in the journal.
// Evict and EvictMore track displaced records until their bodies are reclaimed.
// +k8s:deepcopy-gen=true
type Record struct {
	Jobs      []Publication `json:"jobs"`
	At        time.Time     `json:"at"`
	Evict     string        `json:"evict,omitempty"`
	EvictMore []string      `json:"evict_more,omitempty"`
	Size      int64         `json:"size,omitempty"`
}

// BodyBytes is the total size of the bodies of the record's publications.
func (r Record) BodyBytes() int64 {
	var total int64
	for _, job := range r.Jobs {
		total += int64(len(job.Body))
	}
	return total
}

// Displaced lists the records this index entry displaced and whose bodies have
// not been reclaimed yet, in the order they were displaced.
func (r Record) Displaced() []string {
	displaced := make([]string, 0, 1+len(r.EvictMore))
	if r.Evict != "" {
		displaced = append(displaced, r.Evict)
	}
	return append(displaced, r.EvictMore...)
}

const bodyChunkSize = 1 << 20
const maxBodySize = runtimev1alpha1.MaxWireSize

type publicationManifest struct {
	ID      string `json:"id"`
	Route   string `json:"route"`
	BatchID string `json:"batch_id"`
	Size    int    `json:"size"`
	Chunks  int    `json:"chunks"`
	Hash    string `json:"hash"`
}
type manifest struct {
	Version int                   `json:"version"`
	At      time.Time             `json:"at"`
	Jobs    []publicationManifest `json:"jobs"`
}

func (manifest manifest) validateManifest() error {
	if manifest.Version != 1 || len(manifest.Jobs) == 0 || len(manifest.Jobs) > 16 {
		return errors.New("invalid stage journal manifest")
	}
	total := 0
	for _, job := range manifest.Jobs {
		if job.Size < 0 || job.Size > maxBodySize || job.Chunks != (job.Size+bodyChunkSize-1)/bodyChunkSize {
			return errors.New("invalid stage journal chunk bounds")
		}
		total += job.Size
		if total > 2*maxBodySize {
			return errors.New("stage journal exceeds total payload limit")
		}
	}
	return nil
}

// Read returns independently owned bodies without changing the journal. A manifest
// is the commit marker; incomplete chunk writes cannot become a published result.
func (j *Journal) Read(key string) (Record, bool, error) {
	if !ValidKey(key) {
		return Record{}, false, errors.New("invalid stage journal key")
	}
	var manifest manifest
	found, err := j.store.Load(storeKey(key), &manifest)
	if err != nil || !found {
		return Record{}, found, err
	}
	if err := manifest.validateManifest(); err != nil {
		return Record{}, true, err
	}
	record := Record{At: manifest.At, Jobs: make([]Publication, 0, len(manifest.Jobs))}
	for index, job := range manifest.Jobs {
		body := make([]byte, 0, job.Size)
		for chunkIndex := range job.Chunks {
			var chunk []byte
			present, err := j.store.Load(bodyKey(key, index, chunkIndex), &chunk)
			if err != nil {
				return Record{}, true, err
			}
			expected := min(bodyChunkSize, job.Size-len(body))
			if !present || len(chunk) != expected {
				return Record{}, true, errors.New("stage journal chunk is missing or invalid")
			}
			body = append(body, chunk...)
		}
		sum := sha256.Sum256(body)
		if job.Hash != hex.EncodeToString(sum[:]) {
			return Record{}, true, errors.New("stage journal payload checksum mismatch")
		}
		record.Jobs = append(record.Jobs, Publication{ID: job.ID, Route: job.Route, BatchID: job.BatchID, Body: body})
	}
	return record, true, nil
}

// Size reports the total size of the bodies of the committed record under key,
// from its manifest alone, without reading a body. found is false when no record
// is committed under key.
func (j *Journal) Size(key string) (size int64, found bool, err error) {
	if !ValidKey(key) {
		return 0, false, errors.New("invalid stage journal key")
	}
	var manifest manifest
	found, err = j.store.Load(storeKey(key), &manifest)
	if err != nil || !found {
		return 0, found, err
	}
	if err := manifest.validateManifest(); err != nil {
		return 0, true, err
	}
	for _, job := range manifest.Jobs {
		size += int64(job.Size)
	}
	return size, true, nil
}

// buildManifest validates owned and describes its bodies.
func (owned *Record) buildManifest() (manifest, error) {
	if len(owned.Jobs) == 0 || len(owned.Jobs) > 16 {
		return manifest{}, errors.New("invalid stage journal output count")
	}
	manifest := manifest{Version: 1, At: owned.At, Jobs: make([]publicationManifest, 0, len(owned.Jobs))}
	total := 0
	for _, job := range owned.Jobs {
		if len(job.Body) > maxBodySize {
			return manifest, errors.New("stage journal output exceeds wire limit")
		}
		total += len(job.Body)
		if total > 2*maxBodySize {
			return manifest, errors.New("stage journal exceeds total payload limit")
		}
		sum := sha256.Sum256(job.Body)
		manifest.Jobs = append(manifest.Jobs, publicationManifest{ID: job.ID, Route: job.Route, BatchID: job.BatchID, Size: len(job.Body), Chunks: (len(job.Body) + bodyChunkSize - 1) / bodyChunkSize, Hash: hex.EncodeToString(sum[:])})
	}
	return manifest, nil
}

// Prepare returns the store items that commit record atomically, without
// writing them, so a caller can fold them into a larger transaction. When a
// committed record already exists it wins: found is true and no items return.
// The store must be a store.Transactor.
func (j *Journal) Prepare(key string, record Record) (saved Record, items []store.Item, found bool, err error) {
	if !ValidKey(key) {
		return Record{}, nil, false, errors.New("invalid stage journal key")
	}
	if _, ok := j.store.(store.Transactor); !ok {
		return Record{}, nil, false, errors.New("stage journal store is not transactional")
	}
	if existing, found, err := j.Read(key); err != nil || found {
		return existing, nil, found, err
	}
	owned := record.DeepCopy()
	manifest, err := owned.buildManifest()
	if err != nil {
		return Record{}, nil, false, err
	}
	// A leftover draft or partial attempt is reclaimed before the replacement.
	if err := j.Delete(key); err != nil {
		return Record{}, nil, false, err
	}
	items = make([]store.Item, 0, len(owned.Jobs)+1)
	for index, job := range owned.Jobs {
		for chunkIndex := range manifest.Jobs[index].Chunks {
			start := chunkIndex * bodyChunkSize
			items = append(items, store.Item{Key: bodyKey(key, index, chunkIndex), Value: job.Body[start:min(start+bodyChunkSize, len(job.Body))]})
		}
	}
	items = append(items, store.Item{Key: storeKey(key), Value: manifest})
	return *owned, items, false, nil
}

// Write commits an independent record after all chunks are durable.
// An existing committed record always wins a retry.
func (j *Journal) Write(key string, record Record) (Record, error) {
	if !ValidKey(key) {
		return Record{}, errors.New("invalid stage journal key")
	}
	if transactor, ok := j.store.(store.Transactor); ok {
		// One atomic commit makes the draft redundant: bodies and manifest become
		// durable together or not at all, and the manifest is still the marker.
		saved, items, found, err := j.Prepare(key, record)
		if err != nil || found {
			return saved, err
		}
		if err := transactor.Apply(items); err != nil {
			return Record{}, err
		}
		return saved, nil
	}
	if saved, found, err := j.Read(key); err != nil || found {
		return saved, err
	}
	owned := record.DeepCopy()
	manifest, err := owned.buildManifest()
	if err != nil {
		return Record{}, err
	}
	// A draft names every possible partially written chunk before any body is
	// saved. A retry can reclaim an earlier, larger attempt before replacing it.
	// A committed manifest is never replaced, even if its index save failed.
	if err := j.Delete(key); err != nil {
		return Record{}, err
	}
	if err := j.store.Save(draftKey(key), manifest); err != nil {
		return Record{}, err
	}
	for index, job := range owned.Jobs {
		for chunkIndex := range manifest.Jobs[index].Chunks {
			start := chunkIndex * bodyChunkSize
			if err := j.store.Save(bodyKey(key, index, chunkIndex), job.Body[start:min(start+bodyChunkSize, len(job.Body))]); err != nil {
				return Record{}, err
			}
		}
	}
	if err := j.store.Save(storeKey(key), manifest); err != nil {
		return Record{}, err
	}
	return *owned, nil
}

// Delete reclaims committed or draft chunks and can be retried after failure.
func (j *Journal) Delete(key string) error {
	if !ValidKey(key) {
		return errors.New("invalid stage journal key")
	}
	deleting, ok := j.store.(store.Deleter)
	if !ok {
		return nil
	}
	for _, manifestKey := range []string{storeKey(key), draftKey(key)} {
		var manifest manifest
		found, err := j.store.Load(manifestKey, &manifest)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		if err := manifest.validateManifest(); err != nil {
			return err
		}
		for index, job := range manifest.Jobs {
			for chunkIndex := range job.Chunks {
				if err := deleting.Delete(bodyKey(key, index, chunkIndex)); err != nil {
					return err
				}
			}
		}
		if err := deleting.Delete(manifestKey); err != nil {
			return err
		}
	}
	return nil
}

// New constructs a journal over an explicitly owned storage dependency.
func New(storage store.Interface) *Journal { return &Journal{store: storage} }

func storeKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return "stage/" + hex.EncodeToString(sum[:])
}

func bodyKey(key string, job, chunk int) string {
	return fmt.Sprintf("%s/body/%d/%d", storeKey(key), job, chunk)
}

func draftKey(key string) string { return storeKey(key) + "/pending" }

// ValidKey reports whether a logical journal key fits its storage bounds.
func ValidKey(key string) bool { return strings.TrimSpace(key) != "" && len(key) <= 512 }
