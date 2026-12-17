package manager

import (
	"log/slog"
	"slices"
	"strings"
	"time"

	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/transport/p2p"
)

const (
	// certificateCheckInterval is how often the Manager looks at when the certificates that it
	// issued end.
	certificateCheckInterval = 6 * time.Hour
	// reportedCertificateNodes is how many nodes a record of certificates that are near their end
	// names; its count says how many there are.
	reportedCertificateNodes = 10
)

// nodeCertificateEnd records the validity period of a node certificate.
type nodeCertificateEnd struct {
	id                  string
	notBefore, notAfter time.Time
}

// reportCertificateExpiry says which of the certificates that the Manager issued to the nodes,
// and whether the CA that signs them, are near their end. A node whose certificate ended is
// refused by every peer and cannot be given a deployment, and the nodes that were created
// together end together: nothing else says it before it happens. It looks every
// certificateCheckInterval, the first time when the Manager has started, and runs in the
// owner of the Manager like what it reads.
func (m *Manager) reportCertificateExpiry(now time.Time) {
	starting := m.certificatesCheckedAt.IsZero()
	if !starting && now.Sub(m.certificatesCheckedAt) < certificateCheckInterval {
		return
	}
	m.certificatesCheckedAt = now
	if issuer := m.nodeProvisioning.Issuer; issuer != nil {
		reportSigningAuthority(now, issuer)
	}
	var ends, unreadable []nodeCertificateEnd
	for id, encoded := range m.state.NodeCertificates {
		notBefore, notAfter, err := pki.Validity(encoded)
		if err != nil {
			unreadable = append(unreadable, nodeCertificateEnd{id: id})
			continue
		}
		ends = append(ends, nodeCertificateEnd{id: id, notBefore: notBefore, notAfter: notAfter})
	}
	// The ones that end first are the ones named, and the same ones at every look.
	byEnd := func(a, b nodeCertificateEnd) int {
		if c := a.notAfter.Compare(b.notAfter); c != 0 {
			return c
		}
		return strings.Compare(a.id, b.id)
	}
	slices.SortFunc(ends, byEnd)
	slices.SortFunc(unreadable, byEnd)
	if len(unreadable) > 0 {
		slog.Error("node certificates unreadable", slog.Int("count", len(unreadable)), slog.Any("node_ids", nodeIDs(unreadable)))
	}
	if len(ends) == 0 {
		return
	}
	if starting {
		_, days := p2p.CertificateExpiry(now, ends[0].notAfter)
		slog.Info("node certificates checked", slog.Int("nodes", len(ends)), slog.Time("earliest_not_after", ends[0].notAfter.UTC()), slog.Int("days_left", days))
	}
	var expired, urgent, soon []nodeCertificateEnd
	for _, end := range ends {
		switch state, _ := p2p.ValidityExpiry(now, end.notBefore, end.notAfter); state {
		case p2p.ExpiryExpired:
			expired = append(expired, end)
		case p2p.ExpiryUrgent:
			urgent = append(urgent, end)
		case p2p.ExpirySoon:
			soon = append(soon, end)
		}
	}
	reportNodeCertificates(now, p2p.ExpiryExpired, expired)
	reportNodeCertificates(now, p2p.ExpiryUrgent, urgent)
	reportNodeCertificates(now, p2p.ExpirySoon, soon)
}

// reportSigningAuthority logs the CA that signs the node certificates when it is near its end:
// no node can be created or given a new certificate after it.
func reportSigningAuthority(now time.Time, issuer *pki.Issuer) {
	state, days := p2p.CertificateExpiry(now, issuer.NotAfter())
	notAfter, subject := slog.Time("not_after", issuer.NotAfter().UTC()), slog.String("subject", issuer.Subject())
	switch state {
	case p2p.ExpiryExpired:
		slog.Error("node signing authority expired", notAfter, subject)
	case p2p.ExpiryUrgent:
		slog.Error("node signing authority expires within a week", notAfter, subject, slog.Int("days_left", days))
	case p2p.ExpirySoon:
		slog.Warn("node signing authority expires soon", notAfter, subject, slog.Int("days_left", days))
	}
}

// reportNodeCertificates logs the certificates of the nodes that are in the same state as one
// record, which says how many they are, and names the first of them: those that end first.
func reportNodeCertificates(now time.Time, state p2p.ExpiryState, ends []nodeCertificateEnd) {
	if len(ends) == 0 {
		return
	}
	count, earliest, nodes := slog.Int("count", len(ends)), slog.Time("earliest_not_after", ends[0].notAfter.UTC()), slog.Any("node_ids", nodeIDs(ends))
	_, days := p2p.CertificateExpiry(now, ends[0].notAfter)
	switch state {
	case p2p.ExpiryExpired:
		slog.Error("node certificates expired", count, earliest, nodes)
	case p2p.ExpiryUrgent:
		slog.Error("node certificates expire within a week", count, earliest, nodes, slog.Int("days_left", days))
	case p2p.ExpirySoon:
		slog.Warn("node certificates expire soon", count, earliest, nodes, slog.Int("days_left", days))
	}
}

// nodeIDs are the nodes that a record names, out of all those that it counts.
func nodeIDs(ends []nodeCertificateEnd) []string {
	limit := min(len(ends), reportedCertificateNodes)
	ids := make([]string, 0, limit)
	for _, end := range ends[:limit] {
		ids = append(ids, end.id)
	}
	return ids
}
