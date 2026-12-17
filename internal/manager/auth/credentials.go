package auth

import (
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"strings"
)

// HashPassword creates a salted PBKDF2 credential within the configured password bounds.
func (a *Authenticator) HashPassword(password string) (string, error) {
	if len(password) < 8 || len(password) > 256 {
		return "", errors.New("password must contain 8 to 256 characters")
	}
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return "", err
	}
	key, err := pbkdf2.Key(sha256.New, password, salt[:], 120000, 32)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(salt[:]) + ":" + hex.EncodeToString(key), nil
}

// VerifyPassword compares a password to a validated stored credential in constant time.
func VerifyPassword(password, hash string) bool {
	if len(password) > 256 {
		return false
	}
	parts := strings.Split(hash, ":")
	if len(parts) != 2 {
		return false
	}
	salt, err := hex.DecodeString(parts[0])
	if err != nil || len(salt) != 16 {
		return false
	}
	want, err := hex.DecodeString(parts[1])
	if err != nil || len(want) != 32 {
		return false
	}
	got, err := pbkdf2.Key(sha256.New, password, salt, 120000, 32)
	return err == nil && subtle.ConstantTimeCompare(got, want) == 1
}

// TokenHash derives the durable key without retaining the plaintext session token.
func TokenHash(token string) string {
	digest := sha256.Sum256([]byte(token))
	return hex.EncodeToString(digest[:])
}
