package p2p

import (
	"log/slog"
	"time"
)

// tlsReloadInterval is how often a peer looks at the files of its TLS material for a renewal.
const tlsReloadInterval = 30 * time.Second

// watchTLSFiles reloads renewed certificates without restarting the bus.
func (b *Bus) watchTLSFiles() {
	ticker := time.NewTicker(tlsReloadInterval)
	defer ticker.Stop()
	seen := b.local.current().files
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			seen = b.reloadTLS(seen)
		}
	}
}

// reloadTLS replaces the TLS material in use with what the files hold when they are not what was
// seen of them last, and returns what is seen of them now. What is replaced is a renewal: the
// certificate of the same key, which is what the peers pin, and the authorities that are trusted
// with it. What is not valid is not taken, and is said once, when it is seen; the material in
// use is kept, and what was not taken is not looked at again until the files change.
func (b *Bus) reloadTLS(seen tlsFileStamps) tlsFileStamps {
	current := b.local.current()
	stamps := current.source.tlsFileStamps()
	if stamps == seen {
		return seen
	}
	material, err := current.source.loadMaterial()
	if err != nil {
		slog.Warn("p2p tls reload rejected", slog.String("reason", err.Error()))
		return stamps
	}
	leaf := material.config.Certificates[0].Leaf
	if certificateID(leaf) != certificateID(current.config.Certificates[0].Leaf) {
		// Another key is another identity: it is what the other peers pinned and what the Manager
		// has on record for this peer, and is registered again by starting.
		slog.Warn("p2p tls reload rejected", slog.String("reason", "the certificate is of another key than the one in use; restart to use it"))
		return material.files
	}
	b.local.replace(material)
	// The key survives renewal, the certificate-derived Device ID changes.
	// Republish it on the next heartbeat even if the lease is still valid.
	if b.principal.Manager {
		b.lock.Lock()
		b.registered = false
		b.lock.Unlock()
	}
	// The connections that were made with the material before are not used again.
	b.client.rotate()
	if b.mesh != nil {
		b.mesh.Reset()
	}
	_, days := CertificateExpiry(time.Now(), leaf.NotAfter)
	slog.Info("p2p tls material reloaded", slog.Time("not_after", leaf.NotAfter.UTC()), slog.String("subject", leaf.Subject.CommonName), slog.Int("days_left", days))
	return material.files
}
