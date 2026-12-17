// Package pki signs node certificates with the cluster CA and mints the one-time
// tokens that let a node ask for one. A node generates and keeps its own private key; nothing
// here creates, stores or hands out another party's key.
package pki

import (
	"bytes"
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"os"
	"strconv"
	"time"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// Credentials is the public material that Manager keeps for one node: the certificate that it
// issued and the CA bundle that signs it. The private key belongs to the node and never reaches
// Manager.
type Credentials struct {
	CA          string `json:"ca"`
	Certificate string `json:"certificate"`
}

// LogValue keeps stored node material out of structured logs.
func (c Credentials) LogValue() slog.Value { return slog.StringValue("[redacted node credentials]") }

// Fingerprint returns the public key identity pinned by the peer transport.
func (c Credentials) Fingerprint() string {
	block, _ := pem.Decode([]byte(c.Certificate))
	if block == nil {
		return ""
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

// Validate verifies the stored node identity and both TLS purposes against its trust bundle.
func (c Credentials) Validate(id, endpoint string) error {
	if err := c.ValidateIdentity(id, endpoint); err != nil {
		return err
	}
	host, err := ValidateEndpoint(endpoint)
	if err != nil {
		return err
	}
	block, _ := pem.Decode([]byte(c.Certificate))
	if block == nil {
		return errors.New("invalid stored node certificate")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil || leaf.Subject.CommonName != id || leaf.IsCA {
		return errors.New("invalid stored node certificate identity")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(c.CA)) {
		return errors.New("invalid stored node CA")
	}
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: host, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
			return errors.New("stored node certificate is invalid or expired")
		}
	}
	return nil
}

// ValidateIdentity checks persisted ownership without making an expired node stop Manager.
func (c Credentials) ValidateIdentity(id, endpoint string) error {
	host, err := ValidateEndpoint(endpoint)
	if err != nil {
		return err
	}
	block, _ := pem.Decode([]byte(c.Certificate))
	if block == nil {
		return errors.New("invalid stored node certificate")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil || leaf.Subject.CommonName != id || leaf.IsCA {
		return errors.New("invalid stored node certificate identity")
	}
	if leaf.VerifyHostname(host) != nil {
		return errors.New("stored identity does not match the node address")
	}
	return nil
}

// Issuer holds an immutable CA snapshot. Signing happens in the Manager owner, one request at a
// time; verifying an enrollment token reads only the snapshot, so any goroutine may do it.
type Issuer struct {
	certificate *x509.Certificate // Signing CA selected from the configured trust bundle.
	key         crypto.Signer     // Matching CA private key, never included in node credentials.
	bundle      string            // Public CA trust bundle distributed to nodes.
	tokenKey    []byte            // MAC key for enrollment tokens, derived from the CA key alone.
}

// NotAfter is when the signing CA ends. No node certificate is issued after it, and none that
// outlives it.
func (i *Issuer) NotAfter() time.Time { return i.certificate.NotAfter }

// Subject is the name of the signing CA.
func (i *Issuer) Subject() string { return i.certificate.Subject.CommonName }

// Bundle is the public CA trust bundle that nodes are given to verify their peers with.
func (i *Issuer) Bundle() string { return i.bundle }

// CheckPolicy says whether the signing CA would issue a certificate for the identity: it signs one
// for a key that is made for the purpose and thrown away. A node is told that its address does not
// suit the CA when it is created, not when it first asks for a certificate.
func (i *Issuer) CheckPolicy(id, endpoint string) error {
	key, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return errors.New("generate node key failed")
	}
	_, err = i.Sign(id, endpoint, key, time.Hour)
	return err
}

// MaxRequestBytes bounds a certificate request. One for an Ed25519 key is a few hundred bytes.
const MaxRequestBytes = 4096

// Sign binds the registered endpoint and logical ID to the device public key.
func (i *Issuer) Sign(id, endpoint string, key crypto.PublicKey, ttl time.Duration) (Credentials, error) {
	host, err := ValidateEndpoint(endpoint)
	if err != nil {
		return Credentials{}, err
	}
	if !metav1.ValidID(id) {
		return Credentials{}, errors.New("invalid node certificate identity")
	}
	if !validNodeKey(key) || ttl <= 0 {
		return Credentials{}, errors.New("invalid node certificate request")
	}
	now := time.Now().UTC()
	if now.Before(i.certificate.NotBefore) || !now.Add(5*time.Minute).Before(i.certificate.NotAfter) {
		return Credentials{}, errors.New("node signing CA has expired or is not yet valid")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return Credentials{}, errors.New("generate node certificate serial failed")
	}
	serial.Add(serial, big.NewInt(1))
	until := now.Add(ttl)
	if i.certificate.NotAfter.Before(until) {
		until = i.certificate.NotAfter
	}
	notBefore := now.Add(-5 * time.Minute)
	if i.certificate.NotBefore.After(notBefore) {
		notBefore = i.certificate.NotBefore
	}
	leaf := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: id}, NotBefore: notBefore, NotAfter: until, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	if ip := net.ParseIP(host); ip != nil {
		leaf.IPAddresses = []net.IP{ip}
	} else {
		leaf.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, i.certificate, key, i.key)
	if err != nil {
		return Credentials{}, errors.New("sign node certificate failed")
	}
	credentials := Credentials{CA: i.bundle, Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))}
	if err := credentials.Validate(id, endpoint); err != nil {
		return Credentials{}, errors.New("issued node certificate does not satisfy signing CA policy")
	}
	return credentials, nil
}

// KeyFingerprint is the identity that the peer transport pins for a public key: the SHA-256 of its
// DER encoding, which is what Credentials.Fingerprint reads from a certificate issued for it.
func KeyFingerprint(key crypto.PublicKey) (string, error) {
	der, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		return "", errors.New("invalid node public key")
	}
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:]), nil
}

// DecodeIssued accepts only the public certificate and CA bundle.
func DecodeIssued(encoded string) (Credentials, error) {
	var c Credentials
	decoder := json.NewDecoder(bytes.NewBufferString(encoded))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&c) != nil || decoder.Decode(new(any)) != io.EOF || c.CA == "" {
		return Credentials{}, errors.New("invalid stored node certificate")
	}
	_, ca, err := publicCertificateBundle([]byte(c.CA))
	if err != nil {
		return Credentials{}, errors.New("invalid stored node CA bundle")
	}
	_, certificate, err := publicCertificateBundle([]byte(c.Certificate))
	if err != nil {
		return Credentials{}, errors.New("invalid stored node certificate bundle")
	}
	c.CA, c.Certificate = ca, certificate
	return c, nil
}

// NotAfter returns the expiration time of the stored node certificate.
func NotAfter(encoded string) (time.Time, error) {
	_, notAfter, err := Validity(encoded)
	return notAfter, err
}

// Validity returns the validity interval of the leaf certificate.
func Validity(encoded string) (notBefore, notAfter time.Time, err error) {
	var c Credentials
	invalid := errors.New("invalid stored node certificate")
	if json.Unmarshal([]byte(encoded), &c) != nil {
		return time.Time{}, time.Time{}, invalid
	}
	block, _ := pem.Decode([]byte(c.Certificate))
	if block == nil || block.Type != "CERTIFICATE" {
		return time.Time{}, time.Time{}, invalid
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return time.Time{}, time.Time{}, invalid
	}
	return leaf.NotBefore, leaf.NotAfter, nil
}

// publicCertificateBundle rejects private PEM blocks and rebuilds public bytes,
// so source headers, unrelated text and signing keys can never enter deployments.
func publicCertificateBundle(data []byte) ([]*x509.Certificate, string, error) {
	var certificates []*x509.Certificate
	var public bytes.Buffer
	for len(bytes.TrimSpace(data)) > 0 {
		data = bytes.TrimSpace(data)
		if !bytes.HasPrefix(data, []byte("-----BEGIN CERTIFICATE-----")) {
			return nil, "", errors.New("certificate bundle must contain only valid certificates")
		}
		block, rest := pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" {
			return nil, "", errors.New("certificate bundle must contain only valid certificates")
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, "", errors.New("certificate bundle must contain only valid certificates")
		}
		certificates = append(certificates, certificate)
		public.Write(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}))
		data = rest
	}
	if len(certificates) == 0 {
		return nil, "", errors.New("certificate bundle is empty")
	}
	return certificates, public.String(), nil
}

// Open loads a valid signing CA and matching private key without accessing a database.
func Open(caFile, keyFile string) (*Issuer, error) {
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, errors.New("read node signing CA failed")
	}
	private, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, errors.New("read node signing CA key failed")
	}
	block, rest := pem.Decode(private)
	if block == nil || len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("invalid node signing CA key")
	}
	var parsed any
	switch block.Type {
	case "PRIVATE KEY":
		parsed, err = x509.ParsePKCS8PrivateKey(block.Bytes)
	case "EC PRIVATE KEY":
		parsed, err = x509.ParseECPrivateKey(block.Bytes)
	case "RSA PRIVATE KEY":
		parsed, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	default:
		return nil, errors.New("invalid node signing CA key")
	}
	key, ok := parsed.(crypto.Signer)
	if err != nil || !ok {
		return nil, errors.New("invalid node signing CA key")
	}
	public, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		return nil, errors.New("invalid node signing CA public key")
	}
	certificates, bundle, err := publicCertificateBundle(ca)
	if err != nil {
		return nil, errors.New("node signing CA bundle must contain only valid certificates")
	}
	for _, certificate := range certificates {
		if !bytes.Equal(public, certificate.RawSubjectPublicKeyInfo) {
			continue
		}
		now := time.Now()
		if !certificate.IsCA || !certificate.BasicConstraintsValid || certificate.KeyUsage&x509.KeyUsageCertSign == 0 || now.Before(certificate.NotBefore) || !now.Add(5*time.Minute).Before(certificate.NotAfter) {
			return nil, errors.New("node signing CA is not valid for certificate issuance")
		}
		tokenKey, err := deriveTokenKey(parsed)
		if err != nil {
			return nil, err
		}
		return &Issuer{certificate: certificate, key: key, bundle: bundle, tokenKey: tokenKey}, nil
	}
	return nil, errors.New("node signing CA and key do not match")
}

// ValidateEndpoint returns a concrete DNS or IP host from an externally reachable TLS URL.
func ValidateEndpoint(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	invalid := errors.New("node advertise must be a tls endpoint with a concrete DNS or IP host and port")
	if err != nil || u.Scheme != "tls" || u.User != nil || u.Opaque != "" || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Hostname() == "" {
		return "", invalid
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil || port < 1 || port > 65535 {
		return "", invalid
	}
	host, err := normalizeCertificateHost(u.Hostname())
	if err != nil {
		return "", invalid
	}
	return host, nil
}

// ValidateListen checks a local binding without resolving names or opening sockets.
func ValidateListen(listen string) error {
	host, port, err := net.SplitHostPort(listen)
	number, parseErr := strconv.Atoi(port)
	if err != nil || parseErr != nil || number < 1 || number > 65535 {
		return errors.New("node listen must contain a valid host and port")
	}
	if host != "" && net.ParseIP(host) == nil {
		if _, err := ValidateEndpoint("tls://" + net.JoinHostPort(host, port)); err != nil {
			return errors.New("node listen host must be a DNS name or IP address")
		}
	}
	return nil
}

// NewToken returns an independent 256-bit cryptographically random node token.
func NewToken() (string, error) {
	var value [32]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", errors.New("generate node token failed")
	}
	return base64.RawURLEncoding.EncodeToString(value[:]), nil
}

// ParseRequest reads the public key out of a node's certificate request. The request must be
// well formed, signed by the key it carries (so the node proves that it holds it), and for an
// Ed25519 key. Nothing else in it is used: the name and the hosts of a certificate come from
// the node record, never from what the node says about itself.
func ParseRequest(der []byte) (crypto.PublicKey, error) {
	invalid := errors.New("invalid node certificate request")
	if len(der) == 0 || len(der) > MaxRequestBytes {
		return nil, invalid
	}
	request, err := x509.ParseCertificateRequest(der)
	if err != nil || !bytes.Equal(request.Raw, der) || request.CheckSignature() != nil {
		return nil, invalid
	}
	key := request.PublicKey
	if !validNodeKey(key) {
		return nil, invalid
	}
	return key, nil
}

func validNodeKey(key crypto.PublicKey) bool {
	k, ok := key.(ed25519.PublicKey)
	return ok && len(k) == ed25519.PublicKeySize
}
