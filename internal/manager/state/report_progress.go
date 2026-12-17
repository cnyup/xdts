package state

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"strings"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// Validate checks a persisted Node stream receipt, including
// receipts retained after that Node is removed from the active configuration.
func (progress ReportProgress) Validate(key string) error {
	node, stream, ok := strings.Cut(key, "/")
	digest, err := hex.DecodeString(progress.Digest)
	if !ok || !metav1.ValidID(node) || !ValidUUID(stream) || progress.Sequence == 0 || progress.Sequence > math.MaxInt64 || err != nil || len(digest) != sha256.Size {
		return errors.New("invalid persisted node report progress")
	}
	return nil
}
