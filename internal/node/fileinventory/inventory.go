// Package fileinventory validates file receipts and applies independent control values.
package fileinventory

import (
	"encoding/hex"
	"errors"
	"maps"
	"path"
	"strings"
	"unicode/utf8"

	"xdts.io/mysql/internal/iproto"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// CopyControl clones both mutable file maps in a control value.
func CopyControl(value *runtimev1alpha1.PipelineControl) *runtimev1alpha1.PipelineControl {
	value = iproto.CloneMessage(value)
	value.FileInventory = maps.Clone(value.FileInventory)
	value.FileChanges = maps.Clone(value.FileChanges)
	return value
}

// Validate checks canonical relative paths and SHA-256 file receipts.
// Changes may contain an empty checksum to represent deletion.
func Validate(values map[string]string, changes bool) error {
	if len(values) > 10000 {
		return errors.New("file inventory exceeds entry limit")
	}
	for key, checksum := range values {
		pair, relative, found := strings.Cut(key, "/")
		if !found || !metav1.ValidID(pair) || len(key) > 1024 || !utf8.ValidString(key) || strings.ContainsRune(key, 0) || relative == "" || relative == "." || strings.ContainsRune(relative, '\\') || path.IsAbs(relative) || path.Clean(relative) != relative || relative == ".." || strings.HasPrefix(relative, "../") || relative == ".xdts-staging" || strings.HasPrefix(relative, ".xdts-staging/") {
			return errors.New("invalid file inventory path")
		}
		if changes && checksum == "" {
			continue
		}
		decoded, err := hex.DecodeString(checksum)
		if err != nil || len(decoded) != 32 || strings.ToLower(checksum) != checksum {
			return errors.New("invalid file inventory checksum")
		}
	}
	return nil
}

// Changes returns receipts for completed writes and deletions in a batch.
func Changes(batch *datav1alpha1.DataBatch) map[string]string {
	var changes map[string]string
	for _, event := range batch.Files {
		if event.Kind != "delete" && (event.Kind != "write" || event.ChunkIndex != event.ChunkCount-1) {
			continue
		}
		if changes == nil {
			changes = make(map[string]string)
		}
		checksum := event.Checksum
		if event.Kind == "delete" {
			checksum = ""
		}
		changes[event.PairId+"/"+event.Path] = checksum
	}
	return changes
}

// Apply returns a control with validated changes and independently owned maps.
func Apply(current *runtimev1alpha1.PipelineControl, changes map[string]string) (*runtimev1alpha1.PipelineControl, error) {
	current = iproto.CloneMessage(current)
	if err := Validate(changes, true); err != nil {
		return current, err
	}
	current = CopyControl(current)
	if current.FileInventory == nil && len(changes) > 0 {
		current.FileInventory = make(map[string]string)
	}
	for key, checksum := range changes {
		if checksum == "" {
			delete(current.FileInventory, key)
		} else {
			current.FileInventory[key] = checksum
		}
	}
	current.FileChanges = nil
	return current, Validate(current.FileInventory, false)
}
