package pki

import (
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
)

const (
	enrollmentTokenVersion = "v1"
	enrollmentNonceBytes   = 16
	// MaxEnrollmentTokenBytes bounds a token that is read from outside before it is parsed.
	MaxEnrollmentTokenBytes = 256
	// enrollmentKeyInfo separates the token MAC key from every other use of the CA key; a change
	// to the token format takes a new label with it.
	enrollmentKeyInfo = "xdts node enrollment token v1"
)

// ErrEnrollmentTokenInvalid is what a token that was not minted by this CA for this node says.
var ErrEnrollmentTokenInvalid = errors.New("invalid enrollment token")

// ErrEnrollmentTokenExpired is what a token that was minted for this node and has ended says.
var ErrEnrollmentTokenExpired = errors.New("enrollment token expired")

// EnrollmentToken is what a verified token carries: the nonce that Manager recorded when it
// minted the token, and when the token ends.
type EnrollmentToken struct {
	Nonce   string
	Expires time.Time
}

func (i *Issuer) enrollmentMAC(id, nonce, expires string) []byte {
	mac := hmac.New(sha256.New, i.tokenKey)
	for _, part := range []string{enrollmentTokenVersion, id, nonce, expires} {
		mac.Write([]byte(part))
		mac.Write([]byte{0})
	}
	return mac.Sum(nil)
}

// MintEnrollmentToken returns a token that lets whoever holds it ask for the first certificate of
// node id until expires. The token says nothing that Manager has to remember but its nonce, which
// Manager records so that a later token replaces this one.
func (i *Issuer) MintEnrollmentToken(id string, expires time.Time) (string, EnrollmentToken, error) {
	if id == "" || strings.ContainsRune(id, 0) {
		return "", EnrollmentToken{}, errors.New("invalid enrollment token identity")
	}
	var raw [enrollmentNonceBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", EnrollmentToken{}, errors.New("generate enrollment token failed")
	}
	nonce := base64.RawURLEncoding.EncodeToString(raw[:])
	ends := strconv.FormatInt(expires.Unix(), 10)
	token := strings.Join([]string{enrollmentTokenVersion, nonce, ends, base64.RawURLEncoding.EncodeToString(i.enrollmentMAC(id, nonce, ends))}, ".")
	return token, EnrollmentToken{Nonce: nonce, Expires: time.Unix(expires.Unix(), 0)}, nil
}

// VerifyEnrollmentToken checks, without reading any state, that this CA minted token for node id
// and that it has not ended. Whether it is still the token that Manager expects, and whether it
// was used, are for the owner of the state to say.
func (i *Issuer) VerifyEnrollmentToken(id, token string, now time.Time) (EnrollmentToken, error) {
	if len(token) == 0 || len(token) > MaxEnrollmentTokenBytes || id == "" || strings.ContainsRune(id, 0) {
		return EnrollmentToken{}, ErrEnrollmentTokenInvalid
	}
	parts := strings.Split(token, ".")
	if len(parts) != 4 || parts[0] != enrollmentTokenVersion {
		return EnrollmentToken{}, ErrEnrollmentTokenInvalid
	}
	nonce, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(nonce) != enrollmentNonceBytes {
		return EnrollmentToken{}, ErrEnrollmentTokenInvalid
	}
	seconds, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || strconv.FormatInt(seconds, 10) != parts[2] {
		return EnrollmentToken{}, ErrEnrollmentTokenInvalid
	}
	mac, err := base64.RawURLEncoding.DecodeString(parts[3])
	if err != nil || !hmac.Equal(mac, i.enrollmentMAC(id, parts[1], parts[2])) {
		return EnrollmentToken{}, ErrEnrollmentTokenInvalid
	}
	verified := EnrollmentToken{Nonce: parts[1], Expires: time.Unix(seconds, 0)}
	if !now.Before(verified.Expires) {
		return verified, ErrEnrollmentTokenExpired
	}
	return verified, nil
}

// deriveTokenKey turns the CA private key into the key that signs enrollment tokens. Every
// Manager that signs with the same CA derives the same key, so a token minted by one is verified
// by another, and nothing about the token is kept in the database: a copy of the database cannot
// mint one.
func deriveTokenKey(private any) ([]byte, error) {
	encoded, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return nil, errors.New("invalid node signing CA key")
	}
	key, err := hkdf.Key(sha256.New, encoded, nil, enrollmentKeyInfo, sha256.Size)
	if err != nil {
		return nil, errors.New("derive node enrollment key failed")
	}
	return key, nil
}
