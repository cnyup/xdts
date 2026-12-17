package p2p

import (
	"slices"
	"strings"
	"sync"
	"time"

	"xdts.io/mysql/internal/mesh"
)

// Bound heartbeat size separately from the membership directory. Diagnostics
// must never change leases, directory revisions or connection decisions.
const maxReportedLinks = 256

type linkReports struct {
	mu     sync.Mutex
	latest map[string]nodeLinks
}
type nodeLinks struct {
	deviceID string
	at       time.Time
	links    []mesh.LinkObservation
}

// Only the authenticated reporting node can replace its own observation.
// Include peers sharing a pipeline. Management and relay control sockets are
// never evidence of a direct connection between two data nodes.
func (r *linkReports) record(p Principal, links []mesh.LinkObservation, now time.Time) {
	assigned := make(map[string]bool, len(p.Pipelines))
	for _, id := range p.Pipelines {
		assigned[id] = true
	}
	related := make(map[string]bool)
	for _, peer := range p.Directory {
		if peer.ID == p.ID || !peer.Relay || peer.Certificate == "" {
			continue
		}
		for _, pipeline := range peer.Pipelines {
			if assigned[pipeline] {
				related[peer.ID] = true
				break
			}
		}
	}
	var current []mesh.LinkObservation
	for _, l := range links {
		if !related[l.PeerID] || l.Via != "" && (l.Via == p.ID || l.Via == l.PeerID || len(l.Via) > 80) {
			continue
		}
		delete(related, l.PeerID)
		current = append(current, l)
		if len(current) == maxReportedLinks {
			break
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.latest == nil {
		r.latest = make(map[string]nodeLinks)
	}
	if r.latest[p.ID].at.After(now) {
		return
	}
	r.latest[p.ID] = nodeLinks{p.DeviceID, now, current}
}

func (r *linkReports) snapshot(status mesh.Status, now time.Time) []mesh.LinkReport {
	members := map[string]mesh.Route{}
	for _, peer := range status.Routes {
		members[peer.PeerID] = peer
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []mesh.LinkReport
	for id, v := range r.latest {
		if now.Sub(v.at) >= 3*renewInterval {
			delete(r.latest, id)
			continue
		}
		if peer, ok := members[id]; !ok || peer.RelayOnly || peer.DeviceID != v.deviceID {
			continue
		}
		report := mesh.LinkReport{NodeID: id, ReceivedAt: v.at.UTC(), Links: []mesh.LinkObservation{}}
		for _, l := range v.links {
			if peer, ok := members[l.PeerID]; !ok || peer.RelayOnly {
				continue
			}
			if _, ok := members[l.Via]; l.Via != "" && l.Via != status.PeerID && !ok {
				continue
			}
			report.Links = append(report.Links, l)
		}
		out = append(out, report)
	}
	slices.SortFunc(out, func(a, b mesh.LinkReport) int { return strings.Compare(a.NodeID, b.NodeID) })
	return out
}

func observedLinks(status mesh.Status, dedicated bool) []mesh.LinkObservation {
	if dedicated {
		return nil
	}
	var out []mesh.LinkObservation
	for _, route := range status.Routes {
		if route.Mode == "offline" || route.RelayOnly {
			continue
		}
		out = append(out, mesh.LinkObservation{PeerID: route.PeerID, Via: route.Via, Streams: uint32(route.Streams), RTTMicros: uint32(route.RTTMillis * 1000)})
		if len(out) == maxReportedLinks {
			break
		}
	}
	return out
}
