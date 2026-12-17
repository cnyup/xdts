package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// sqlReceiptIdentity scopes a batch to the target and position epoch.
// Resetting the position starts a new epoch so transactions can be replayed.
func sqlReceiptIdentity(source *corev1alpha1.DataSource, epoch uint64, batch string) string {
	digest := sha256.Sum256([]byte(source.Id + "\x00" + batch + "\x00" + strconv.FormatUint(epoch, 10)))
	return "e3_" + hex.EncodeToString(digest[:])
}
