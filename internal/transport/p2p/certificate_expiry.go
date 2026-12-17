package p2p

import (
	"crypto/x509"
	"log/slog"
	"time"
)

const (
	// certificateWatchInterval is how often a peer looks at when its certificates expire.
	certificateWatchInterval = 6 * time.Hour
	// certificateWarnWithin is how long before its expiry a certificate is reported.
	certificateWarnWithin = 30 * 24 * time.Hour
	// certificateUrgentWithin is how long before its expiry a certificate is reported as
	// an error: a certificate that expires is refused by every peer, at the same time.
	certificateUrgentWithin = 7 * 24 * time.Hour
	// warnLifeShare and urgentLifeShare are the parts of its life that a certificate that lives less than
	// those distances has them at: a share of the life that is smaller than the third that a node renews
	// with, so that a node that renews on time is never reported.
	warnLifeShare   = 6
	urgentLifeShare = 20
)

// ExpiryState classifies certificate lifetime consistently across managers and peers.
type ExpiryState int

const (
	// ExpiryFar is further from its end than the distance of ExpirySoon; there is nothing to report.
	ExpiryFar ExpiryState = iota
	// ExpirySoon is within 30 days of its end, or within the sixth of its life if that is less.
	ExpirySoon
	// ExpiryUrgent is within 7 days of its end, or within the twentieth of its life if that is less.
	ExpiryUrgent
	// ExpiryExpired is past its end.
	ExpiryExpired
)

// watchCertificates reports when the certificate of this peer and the authorities that it
// trusts expire, when it starts and then at every interval, until the bus is closed. A
// certificate that expires is refused by every peer at once, and nothing else says that it
// will: the handshake that fails says that it has.
func (b *Bus) watchCertificates(interval time.Duration) {
	b.reportCertificateExpiry(time.Now(), true)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case now := <-ticker.C:
			b.reportCertificateExpiry(now, false)
		}
	}
}

// reportCertificateExpiry logs the certificates that are near their end. At the start it also
// logs when the certificate of this peer expires, whatever that is, so that it is known.
func (b *Bus) reportCertificateExpiry(now time.Time, starting bool) {
	material := b.local.current()
	if len(material.config.Certificates) > 0 && material.config.Certificates[0].Leaf != nil {
		leaf := material.config.Certificates[0].Leaf
		state, days := ValidityExpiry(now, leaf.NotBefore, leaf.NotAfter)
		state.reportCertificate(days, leaf, false)
		if starting && state == ExpiryFar {
			slog.Info("p2p certificate loaded", slog.Time("not_after", leaf.NotAfter.UTC()), slog.String("subject", leaf.Subject.CommonName), slog.Int("days_left", days))
		}
	}
	for _, authority := range material.authorities {
		state, days := CertificateExpiry(now, authority.NotAfter)
		state.reportCertificate(days, authority, true)
	}
}

// reportCertificate logs approaching or expired certificates.
func (state ExpiryState) reportCertificate(days int, certificate *x509.Certificate, authority bool) {
	notAfter, subject := slog.Time("not_after", certificate.NotAfter.UTC()), slog.String("subject", certificate.Subject.CommonName)
	switch {
	case state == ExpiryExpired && !authority:
		slog.Error("p2p certificate expired", notAfter, subject)
	case state == ExpiryUrgent && !authority:
		slog.Error("p2p certificate expires within a week", notAfter, subject, slog.Int("days_left", days))
	case state == ExpirySoon && !authority:
		slog.Warn("p2p certificate expires soon", notAfter, subject, slog.Int("days_left", days))
	case state == ExpiryExpired:
		slog.Error("p2p authority certificate expired", notAfter, subject)
	case state == ExpiryUrgent:
		slog.Error("p2p authority certificate expires within a week", notAfter, subject, slog.Int("days_left", days))
	case state == ExpirySoon:
		slog.Warn("p2p authority certificate expires soon", notAfter, subject, slog.Int("days_left", days))
	}
}

// CertificateExpiry says how near a certificate that is valid until notAfter is to its end at
// now, and how many whole days are left of it, which is 0 once it has expired.
func CertificateExpiry(now, notAfter time.Time) (ExpiryState, int) {
	return expiryWithin(now, notAfter, certificateWarnWithin, certificateUrgentWithin)
}

// ValidityExpiry is CertificateExpiry for a certificate whose whole validity is known. A certificate
// that lives long enough is reported at the same distances; one that lives less is reported at a share
// of its life instead, which is below the third that a node renews its certificate at. A certificate
// of 24 hours is renewed with 8 hours left and reported with 4: not for the whole of its life, and not
// while it is being renewed on time.
func ValidityExpiry(now, notBefore, notAfter time.Time) (ExpiryState, int) {
	warn, urgent := certificateWarnWithin, certificateUrgentWithin
	if life := notAfter.Sub(notBefore); life > 0 && !notBefore.IsZero() {
		warn, urgent = min(warn, life/warnLifeShare), min(urgent, life/urgentLifeShare)
	}
	return expiryWithin(now, notAfter, warn, urgent)
}

// expiryWithin says how near a certificate that is valid until notAfter is to its end, given the
// distances that make it soon and urgent.
func expiryWithin(now, notAfter time.Time, warn, urgent time.Duration) (ExpiryState, int) {
	left := notAfter.Sub(now)
	switch {
	case left <= 0:
		return ExpiryExpired, 0
	case left <= urgent:
		return ExpiryUrgent, int(left / (24 * time.Hour))
	case left <= warn:
		return ExpirySoon, int(left / (24 * time.Hour))
	}
	return ExpiryFar, int(left / (24 * time.Hour))
}
