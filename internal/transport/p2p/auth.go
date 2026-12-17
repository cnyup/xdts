package p2p

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Authentication binds a short-lived request signature to its entire body.
// It deliberately contains no credential value.
type Authentication struct {
	Certificate string `json:"certificate,omitempty"` // Replaced by the server with the authenticated TLS public key fingerprint.
	ID          string `json:"id"`
	At          int64  `json:"at"`
	Nonce       string `json:"nonce"`
	Digest      string `json:"digest"`
	Signature   string `json:"signature"`
}

// Authorizer verifies the Node identity and returns its current assignments.
type Authorizer func(context.Context, Authentication) (Principal, error)

// DirectoryProvider returns independent grants from one committed Manager state.
type DirectoryProvider func(context.Context) ([]Principal, error)

// ErrUnauthorized indicates an invalid peer identity or assignment.
var ErrUnauthorized = errors.New("P2P permission denied")

func (a Authentication) payload() string {
	return fmt.Sprintf("p2p-v1\n%s\n%d\n%s\n%s", a.ID, a.At, a.Nonce, a.Digest)
}

// Verify checks an identity signature without exposing its token.
func (a Authentication) Verify(token string, now time.Time) bool {
	if len(token) < 16 || a.ID == "" || len(a.Nonce) != 64 || len(a.Digest) != 64 || a.At < now.Add(-2*time.Minute).Unix() || a.At > now.Add(2*time.Minute).Unix() {
		return false
	}
	signature, err := hex.DecodeString(a.Signature)
	return err == nil && hmac.Equal(signature, mac(token, a.payload()))
}

func (ticket deliveryTicket) sign(secret string) (string, error) {
	body, err := json.Marshal(ticket)
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(body)
	return payload + "." + base64.RawURLEncoding.EncodeToString(mac(secret, payload)), nil
}

func authenticate(id, secret string, body []byte) (Authentication, error) {
	nonce, err := newSecret()
	if err != nil {
		return Authentication{}, err
	}
	a := Authentication{ID: id, At: time.Now().Unix(), Nonce: nonce, Digest: digest(body)}
	a.Signature = hex.EncodeToString(mac(secret, a.payload()))
	return a, nil
}

func verifyTicket(secret, signed string) (deliveryTicket, error) {
	var ticket deliveryTicket
	payload, signature, ok := strings.Cut(signed, ".")
	if !ok || len(signed) > 8192 {
		return ticket, errors.New("invalid P2P delivery credential")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || !hmac.Equal(decoded, mac(secret, payload)) {
		return ticket, errors.New("invalid P2P delivery credential")
	}
	body, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil || json.Unmarshal(body, &ticket) != nil {
		return ticket, errors.New("invalid P2P delivery credential")
	}
	return ticket, nil
}

func newSecret() (string, error) {
	var data [32]byte
	if _, err := rand.Read(data[:]); err != nil {
		return "", errors.New("generate P2P session failed")
	}
	return hex.EncodeToString(data[:]), nil
}

func digest(body []byte) string {
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:])
}

func mac(secret, value string) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	_, _ = h.Write([]byte(value))
	return h.Sum(nil)
}
