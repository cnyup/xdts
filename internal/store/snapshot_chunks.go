package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	snapshotVersion        = 1
	chunkedSnapshotVersion = 2
	snapshotChunkSize      = 1 << 20
	inlineSnapshotLimit    = 8 << 20
	maxSnapshotSize        = 256 << 20
)

// Deleter is optional for stores that can reclaim expired runtime records.
// Delete succeeds when the key is already absent.
type Deleter interface{ Delete(string) error }

type runtimeSnapshotManifest struct {
	size   int
	chunks int
	hash   []byte
}

func (row snapshotRow) decodeManifest() (runtimeSnapshotManifest, error) {
	switch row.Version {
	case snapshotVersion:
		if len(row.Payload) > maxSnapshotSize+28 {
			return runtimeSnapshotManifest{}, errors.New("invalid runtime snapshot payload")
		}
		return runtimeSnapshotManifest{size: len(row.Payload)}, nil
	case chunkedSnapshotVersion:
		size, chunks := row.Size, row.Chunks
		if size < 1 || size > maxSnapshotSize+28 || chunks < 1 || int64(chunks) != (size+snapshotChunkSize-1)/snapshotChunkSize || len(row.Hash) != sha256.Size {
			return runtimeSnapshotManifest{}, errors.New("invalid runtime snapshot manifest")
		}
		return runtimeSnapshotManifest{size: int(size), chunks: chunks, hash: row.Hash}, nil
	default:
		return runtimeSnapshotManifest{}, errors.New("unsupported runtime snapshot version")
	}
}

// findSnapshot returns the saved row for key, or false when it is absent.
func findSnapshot(tx *gorm.DB, key string) (snapshotRow, bool, error) {
	var rows []snapshotRow
	if err := tx.Where("id = ?", key).Limit(1).Find(&rows).Error; err != nil {
		return snapshotRow{}, false, err
	}
	if len(rows) == 0 {
		return snapshotRow{}, false, nil
	}
	return rows[0], true, nil
}

func findChunk(tx *gorm.DB, id string) ([]byte, bool, error) {
	var rows []snapshotChunk
	if err := tx.Where("id = ?", id).Limit(1).Find(&rows).Error; err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	return rows[0].Payload, true, nil
}

func readSnapshot(tx *gorm.DB, key string) ([]byte, bool, error) {
	row, found, err := findSnapshot(tx, key)
	if err != nil || !found {
		return nil, false, err
	}
	manifest, err := row.decodeManifest()
	if err != nil {
		return nil, false, err
	}
	if manifest.chunks == 0 {
		return bytes.Clone(row.Payload), true, nil
	}
	payload := make([]byte, 0, manifest.size)
	for index := range manifest.chunks {
		chunk, present, err := findChunk(tx, snapshotChunkID(key, index))
		if err != nil {
			return nil, false, err
		}
		if !present {
			return nil, false, errors.New("runtime snapshot chunk is missing")
		}
		if len(chunk) != min(snapshotChunkSize, manifest.size-index*snapshotChunkSize) {
			return nil, false, errors.New("invalid runtime snapshot chunk")
		}
		payload = append(payload, chunk...)
	}
	digest := sha256.Sum256(payload)
	if !bytes.Equal(digest[:], manifest.hash) {
		return nil, false, errors.New("runtime snapshot checksum mismatch")
	}
	return payload, true, nil
}

func writeSnapshot(tx *gorm.DB, key string, payload []byte) error {
	if len(payload) > maxSnapshotSize+28 {
		return errors.New("runtime snapshot exceeds 256 MiB limit")
	}
	previous, exists, err := findSnapshot(tx, key)
	if err != nil {
		return err
	}
	var oldManifest runtimeSnapshotManifest
	if exists {
		if oldManifest, err = previous.decodeManifest(); err != nil {
			return err
		}
	}
	count := 0
	var row snapshotRow
	if len(payload) > inlineSnapshotLimit {
		count = (len(payload) + snapshotChunkSize - 1) / snapshotChunkSize
		digest := sha256.Sum256(payload)
		for index := range count {
			part := payload[index*snapshotChunkSize : min((index+1)*snapshotChunkSize, len(payload))]
			if index < oldManifest.chunks {
				oldPart, present, err := findChunk(tx, snapshotChunkID(key, index))
				if err != nil {
					return err
				}
				if present && bytes.Equal(part, oldPart) {
					continue
				}
			}
			if err := upsert(tx, &snapshotChunk{ID: snapshotChunkID(key, index), Payload: part}); err != nil {
				return err
			}
		}
		if oldManifest.chunks == count && oldManifest.size == len(payload) && bytes.Equal(oldManifest.hash, digest[:]) {
			return nil
		}
		row = snapshotRow{ID: key, Version: chunkedSnapshotVersion, Size: int64(len(payload)), Chunks: count, Hash: digest[:]}
	} else {
		if exists && oldManifest.chunks == 0 && bytes.Equal(payload, previous.Payload) {
			return nil
		}
		row = snapshotRow{ID: key, Version: snapshotVersion, Payload: payload}
	}
	if oldManifest.chunks > count {
		if err := deleteChunks(tx, key, count, oldManifest.chunks); err != nil {
			return err
		}
	}
	return upsert(tx, &row)
}

func deleteSnapshot(tx *gorm.DB, key string) error {
	previous, found, err := findSnapshot(tx, key)
	if err != nil || !found {
		return err
	}
	manifest, err := previous.decodeManifest()
	if err != nil {
		return err
	}
	if err := deleteChunks(tx, key, 0, manifest.chunks); err != nil {
		return fmt.Errorf("delete runtime chunk: %w", err)
	}
	return tx.Where("id = ?", key).Delete(&snapshotRow{}).Error
}

func deleteChunks(tx *gorm.DB, key string, from, to int) error {
	for index := from; index < to; index++ {
		if err := tx.Where("id = ?", snapshotChunkID(key, index)).Delete(&snapshotChunk{}).Error; err != nil {
			return err
		}
	}
	return nil
}

func upsert(tx *gorm.DB, value any) error {
	return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(value).Error
}

func snapshotChunkID(key string, index int) string {
	digest := sha256.Sum256([]byte(key))
	return hex.EncodeToString(digest[:]) + "." + strconv.Itoa(index)
}
