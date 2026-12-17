package p2p

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

const (
	// enrollRetryWindow is how long a Node that holds an enrollment token waits for a Manager that
	// cannot be reached, before it stops. A refusal does not wait: it is final.
	enrollRetryWindow = 2 * time.Minute
	// enrollRetryPause is how long it waits between two rounds of the Managers.
	enrollRetryPause = 2 * time.Second
)

// complete makes the pending key the key of the Node: the mark of the token is kept, and the key is
// moved to its place.
func (f credentialFiles) complete(mark, pending string) error {
	if err := writeFileAtomic(f.enrolledPath(), []byte(mark), 0o600); err != nil {
		return err
	}
	if err := renameDurably(pending, f.keyFile); err != nil {
		return err
	}
	f.discardStale()
	return nil
}

// withMessageKey loads the message key issued during enrollment.
func (f credentialFiles) withMessageKey(cfg Config) (Config, error) {
	stored, err := readText(f.tokenPath())
	if err != nil {
		return cfg, fmt.Errorf("read node token failed: %w", err)
	}
	if len(stored) < 16 {
		return cfg, errors.New("missing or invalid stored node message key")
	}
	cfg.Token = stored
	return cfg, nil
}

// checkGrant refuses a certificate that cannot be the Node's before anything of it is kept: it must
// be for the key that was generated, name the Node, and be valid, for the address that the Node
// advertises, against the authorities that the Node trusts, as a server and as a client.
func (cfg Config) checkGrant(roots *x509.CertPool, key crypto.Signer, grant Grant) error {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return errors.New("encode node key failed")
	}
	pair, err := tls.X509KeyPair([]byte(grant.Certificate), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	if err != nil {
		return errors.New("the certificate the manager issued is not for the key of this node")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.Subject.CommonName != cfg.ID {
		return errors.New("the certificate the manager issued does not name this node")
	}
	intermediates := x509.NewCertPool()
	for _, certificate := range pair.Certificate[1:] {
		if parsed, err := x509.ParseCertificate(certificate); err == nil {
			intermediates.AddCert(parsed)
		}
	}
	options := x509.VerifyOptions{Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	if cfg.Advertise != "" {
		if endpoint, err := url.Parse(cfg.Advertise); err == nil {
			options.DNSName = endpoint.Hostname()
		}
	}
	if _, err := leaf.Verify(options); err != nil {
		return errors.New("the certificate the manager issued is not valid for server authentication at the advertised address")
	}
	options.DNSName, options.KeyUsages = "", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if _, err := leaf.Verify(options); err != nil {
		return errors.New("the certificate the manager issued is not valid for client authentication")
	}
	return nil
}

// Bootstrap restores the node message key or enrolls a new local key pair.
// The pending key is durable before sending the CSR so a restart can finish
// an interrupted enrollment with the same key and token.
func (cfg Config) Bootstrap(ctx context.Context) (Config, error) {
	files := newCredentialFiles(cfg)
	if cfg.EnrollmentToken == "" {
		return files.withMessageKey(cfg)
	}
	if cfg.ID == "" || len(cfg.Managers) == 0 || cfg.CAFile == "" || cfg.CertFile == "" || cfg.KeyFile == "" {
		return cfg, errors.New("incomplete device deployment package")
	}
	mark := tokenMark(cfg.EnrollmentToken)
	pending := files.pendingPath(mark)
	// Enrolled with this token already: nothing to do.
	if text, _ := readText(files.enrolledPath()); text == mark && pairs(cfg.CertFile, cfg.KeyFile) {
		return files.withMessageKey(cfg)
	}
	// An earlier run was cut off after the certificate was put in place and before the key was: the
	// certificate is for the pending key, and everything that is left is local.
	if stored, _ := readText(files.tokenPath()); stored != "" && pairs(cfg.CertFile, pending) {
		if err := files.complete(mark, pending); err != nil {
			return cfg, fmt.Errorf("finish node enrollment failed: %w", err)
		}
		slog.Info("node enrollment finished", slog.String("node_id", cfg.ID))
		return files.withMessageKey(cfg)
	}
	roots, err := loadRoots(cfg.CAFile)
	if err != nil {
		return cfg, err
	}
	for _, dir := range []string{files.dir, filepath.Dir(cfg.CertFile)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return cfg, fmt.Errorf("create node credentials directory failed: %w", err)
		}
	}
	key, err := files.pendingKey(mark)
	if err != nil {
		return cfg, err
	}
	request, err := newEnrollmentRequest(cfg, key)
	if err != nil {
		return cfg, err
	}
	grant, err := cfg.enrollWithManagers(ctx, roots, request)
	if err != nil {
		return cfg, err
	}
	if len(grant.Secret) < 16 {
		return cfg, errors.New("the manager issued no usable key for the messages of this node")
	}
	if err := cfg.checkGrant(roots, key, grant); err != nil {
		return cfg, err
	}
	// The token goes first, then the certificate, then the mark, and the key last: a certificate is
	// never in place for a key that is not, and a restart can finish what was cut off at any of them.
	if err := writeFileAtomic(files.tokenPath(), []byte(grant.Secret), 0o600); err != nil {
		return cfg, fmt.Errorf("keep node token failed: %w", err)
	}
	if err := writeFileAtomic(cfg.CertFile, []byte(grant.Certificate), 0o644); err != nil {
		return cfg, fmt.Errorf("keep node certificate failed: %w", err)
	}
	if err := files.complete(mark, pending); err != nil {
		return cfg, fmt.Errorf("keep node key failed: %w", err)
	}
	slog.Info("node enrolled", slog.String("node_id", cfg.ID), slog.Time("not_after", grant.NotAfter.UTC()))
	cfg.Token = grant.Secret
	return cfg, nil
}

// enrollWithManagers asks the Managers, in order, until one grants the certificate. A Manager that
// cannot be reached is skipped, and the round is made again after a pause until the window has run
// out; one that refuses ends it, since no other will grant what it refused.
func (cfg Config) enrollWithManagers(ctx context.Context, roots *x509.CertPool, request EnrollmentRequest) (Grant, error) {
	window, pause := enrollRetryWindow, enrollRetryPause
	deadline := time.Now().Add(window)
	var last error
	for {
		for _, endpoint := range cfg.Managers {
			grant, err := request.requestEnrollment(ctx, roots, endpoint)
			if err == nil {
				return grant, nil
			}
			if errors.Is(err, ErrEnrollmentRefused) {
				return Grant{}, fmt.Errorf("%w by the manager: the enrollment token is wrong, was used, was replaced or has ended; generate a new deployment package for this node", ErrEnrollmentRefused)
			}
			last = err
		}
		slog.Warn("node enrollment is waiting for a manager", slog.Int("managers", len(cfg.Managers)), slog.String("reason", last.Error()))
		if ctx.Err() != nil {
			return Grant{}, ctx.Err()
		}
		if time.Now().Add(pause).After(deadline) {
			return Grant{}, fmt.Errorf("no manager could be reached to enroll this node: %w", last)
		}
		if !pauseFor(ctx, pause) {
			return Grant{}, ctx.Err()
		}
	}
}

// tokenMark identifies the enrollment token by its SHA-256 digest.
func tokenMark(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// loadRoots reads the authorities that the Node trusts. They are the ones it was deployed with: an
// enrollment never replaces them with what a Manager says they are.
func loadRoots(caFile string) (*x509.CertPool, error) {
	data, err := os.ReadFile(caFile)
	if err != nil {
		return nil, errors.New("read P2P CA failed")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return nil, errors.New("invalid P2P CA certificate")
	}
	return roots, nil
}

// newEnrollmentRequest is the request for a certificate for key. The name in it is the id of the
// Node, as a courtesy: the Manager signs for the node that the token was minted for, and takes
// nothing else from the request but the key.
func newEnrollmentRequest(cfg Config, key crypto.Signer) (EnrollmentRequest, error) {
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: cfg.ID}}, key)
	if err != nil {
		return EnrollmentRequest{}, errors.New("create node certificate request failed")
	}
	return EnrollmentRequest{NodeID: cfg.ID, Token: cfg.EnrollmentToken, CSR: der}, nil
}

// pauseFor waits, and says whether it did: it stops when the context ends.
func pauseFor(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
