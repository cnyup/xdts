package state

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
)

// Validate rejects malformed token hashes, user IDs and expiry times.
func (value UserSession) Validate(key string) error {
	digest, err := hex.DecodeString(key)
	if err != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != key || strings.TrimSpace(value.UserID) == "" || len(value.UserID) > 80 || value.Expires.Year() < 1000 || value.Expires.Year() > 9999 {
		return errors.New("invalid manager session")
	}
	return nil
}
