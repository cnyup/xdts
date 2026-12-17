package manager

import (
	"context"
	"log/slog"
	"time"

	"xdts.io/mysql/internal/transport/p2p"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

func (m *Manager) updateNodeLiveness(ctx context.Context, now time.Time) bool {
	var relays map[string]p2p.RelayRegistration
	if monitor, ok := m.bus.(interface {
		RelayRegistrations(context.Context) (map[string]p2p.RelayRegistration, error)
	}); ok {
		readCtx, cancel := context.WithTimeout(ctx, time.Second)
		var err error
		relays, err = monitor.RelayRegistrations(readCtx)
		cancel()
		if err != nil {
			slog.Warn("relay liveness read deferred")
			relays = nil
		}
	}
	changed := false
	for _, node := range m.state.Snapshot.Nodes {
		lastSeen := metav1.Time(node.LastSeen)
		status := node.Status
		if relay, ok := relays[node.Id]; ok && !relay.LastSeen.Before(lastSeen) {
			fingerprint := m.issuedCertificateFingerprint(node.Id)
			if relay.Online && node.Enabled && fingerprint != "" && fingerprint == relay.Certificate {
				status = "ONLINE"
				if relay.LastSeen.After(lastSeen) {
					node.LastSeen = metav1.Timestamp(relay.LastSeen)
					changed = true
				}
			} else if status == "ONLINE" {
				status = "OFFLINE"
			}
		} else if status == "ONLINE" && now.Sub(lastSeen) > m.config.HeartbeatTimeoutDuration() {
			status = "OFFLINE"
		}
		if status != node.Status {
			node.Status = status
			changed = true
		}
	}
	return changed
}
