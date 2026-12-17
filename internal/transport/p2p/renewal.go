package p2p

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"log/slog"
	"math/big"
	"net/url"
	"time"
)

const (
	// renewalCheckInterval is how often a Node looks at whether its certificate is due.
	renewalCheckInterval = time.Hour
	// renewalRetryInterval is how long a Node waits after a renewal that failed.
	renewalRetryInterval = 10 * time.Minute
	// renewalNoGainInterval is how long a Node waits after a Manager answered with a certificate that
	// ends no later than the one it has, which is what the CA that signs it allows.
	renewalNoGainInterval = 6 * time.Hour
	// renewalAttempt is the longest that one renewal takes.
	renewalAttempt = 30 * time.Second
)

// renewable reports whether the device enrolled with a manager and can renew automatically.
func (c Config) renewable() bool {
	return fileExists(newCredentialFiles(c).enrolledPath())
}

// watchRenewal keeps the certificate of a Node from running out: when a third of its life is left
// it asks the Manager for a new certificate for the same key, and puts it where the certificate is
// read from, which the reload of the TLS material takes it from. The Manager need not be there
// the whole time, only once in the last third, and the Node goes on with the certificate it has
// until it has another. The certificate of a Manager is not issued this way, and nor is that of a
// Node that was deployed with its own PKI: such a Node does not run this at all, see renewable.
func (b *Bus) watchRenewal() {
	wait := jitter(renewalCheckInterval)
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = b.renewIfDue()
	}
}

// renewIfDue renews the certificate if it is due, and returns how long to wait for the next look.
func (b *Bus) renewIfDue() time.Duration {
	leaf := b.local.leaf()
	if !renewalDue(time.Now(), leaf) {
		return jitter(renewalCheckInterval)
	}
	ctx, cancel := context.WithTimeout(b.ctx, renewalAttempt)
	defer cancel()
	renewed, err := b.renewCertificate(ctx, leaf)
	switch {
	case err == nil:
		slog.Info("p2p certificate renewed", slog.Time("not_after", renewed.UTC()), slog.String("node_id", b.config.ID))
		return jitter(renewalCheckInterval)
	case errors.Is(err, errNoLaterCertificate):
		slog.Warn("p2p certificate cannot be renewed any later", slog.Time("not_after", leaf.NotAfter.UTC()), slog.String("reason", "the signing CA ends with it"))
		return renewalNoGainInterval
	case errors.Is(err, errForbidden):
		slog.Error("p2p certificate renewal refused by the manager; generate a new deployment package for this node and enroll it again", slog.Time("not_after", leaf.NotAfter.UTC()))
	case b.ctx.Err() != nil:
		return renewalRetryInterval
	default:
		slog.Warn("p2p certificate renewal failed", slog.Time("not_after", leaf.NotAfter.UTC()), slog.String("reason", err.Error()))
	}
	return renewalRetryInterval
}

// errNoLaterCertificate indicates that the issuer cannot extend the current certificate's
// validity.
var errNoLaterCertificate = errors.New("the manager issued no later certificate")

// renewCertificate asks a Manager for a new certificate for the key of this Node, and, if it is one
// that this Node can use, writes it where it is read from and waits for the TLS material to take it
// in. It returns when the new certificate ends.
func (b *Bus) renewCertificate(ctx context.Context, current *x509.Certificate) (time.Time, error) {
	material := b.local.current()
	signer, ok := material.config.Certificates[0].PrivateKey.(crypto.Signer)
	if !ok {
		return time.Time{}, errors.New("the node key cannot sign a certificate request")
	}
	request, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: b.config.ID}}, signer)
	if err != nil {
		return time.Time{}, errors.New("create node certificate request failed")
	}
	auth, err := authenticate(b.config.ID, b.config.Token, request)
	if err != nil {
		return time.Time{}, err
	}
	var grant Grant
	var last error = errCoordinatorUnavailable
	for _, endpoint := range b.config.Managers {
		attempt, stop := context.WithTimeout(ctx, 5*time.Second)
		grant, err = b.client.renew(attempt, endpoint, auth, request)
		stop()
		if err == nil {
			last = nil
			break
		}
		last = err
		if errors.Is(err, errForbidden) || errors.Is(err, errInvalid) {
			return time.Time{}, err
		}
	}
	if last != nil {
		return time.Time{}, last
	}
	leaf, err := b.config.checkRenewal(material, current, grant)
	if err != nil {
		return time.Time{}, err
	}
	if err := writeFileAtomic(b.config.CertFile, []byte(grant.Certificate), 0o644); err != nil {
		return time.Time{}, err
	}
	// The material is read again from the files at the next look at them, see watchTLSFiles. What is
	// said is said once it is in use.
	if !b.awaitMaterial(ctx, leaf) {
		return leaf.NotAfter, errors.New("the renewed certificate was written and is not in use yet")
	}
	return leaf.NotAfter, nil
}

// checkRenewal refuses a certificate that is not what a renewal is: for the key in use, naming this
// Node, valid against the authorities it trusts for the address it advertises, and ending later than
// the one in use.
func (cfg Config) checkRenewal(material *tlsMaterial, current *x509.Certificate, grant Grant) (*x509.Certificate, error) {
	certificates, err := parseCertificates([]byte(grant.Certificate))
	if err != nil || len(certificates) == 0 {
		return nil, errInvalid
	}
	leaf := certificates[0]
	if certificateID(leaf) != certificateID(current) || leaf.Subject.CommonName != cfg.ID {
		return nil, errInvalid
	}
	intermediates := x509.NewCertPool()
	for _, certificate := range certificates[1:] {
		intermediates.AddCert(certificate)
	}
	options := x509.VerifyOptions{Roots: material.config.RootCAs, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	if endpoint, err := url.Parse(cfg.Advertise); err == nil && cfg.Advertise != "" {
		options.DNSName = endpoint.Hostname()
	}
	if _, err := leaf.Verify(options); err != nil {
		return nil, errInvalid
	}
	options.DNSName, options.KeyUsages = "", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if _, err := leaf.Verify(options); err != nil {
		return nil, errInvalid
	}
	if !leaf.NotAfter.After(current.NotAfter) {
		return nil, errNoLaterCertificate
	}
	return leaf, nil
}

// awaitMaterial waits until the TLS material in use is the certificate that was renewed, which the
// reload of the files does within its interval, and says whether it was.
func (b *Bus) awaitMaterial(ctx context.Context, renewed *x509.Certificate) bool {
	deadline := time.Now().Add(2*tlsReloadInterval + 5*time.Second)
	for time.Now().Before(deadline) {
		if b.local.leaf().NotAfter.Equal(renewed.NotAfter) {
			return true
		}
		if !pause(ctx, 200*time.Millisecond) {
			return false
		}
	}
	return false
}

// renewalDue reports whether the certificate has at most one third of its lifetime
// remaining.
func renewalDue(now time.Time, leaf *x509.Certificate) bool {
	lifetime := leaf.NotAfter.Sub(leaf.NotBefore)
	return leaf.NotAfter.Sub(now) <= lifetime/3
}

// jitter spreads the checks of the Nodes of a cluster that were deployed together.
func jitter(interval time.Duration) time.Duration {
	spread, err := rand.Int(rand.Reader, big.NewInt(int64(interval/10)+1))
	if err != nil {
		return interval
	}
	return interval - interval/20 + time.Duration(spread.Int64())
}
