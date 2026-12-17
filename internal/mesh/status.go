package mesh

import (
	"maps"
	"slices"
	"time"

	"xdts.io/mysql/internal/relay"
)

type load struct{ active, capacity uint32 }

// MeshLoad returns the local relay pool counters.
func (n *Node) MeshLoad() relay.Stats { return n.pool.Stats() }

// LinkObservation describes a node-to-node session, never a pipeline grant.
type LinkObservation struct {
	PeerID    string `json:"peer_id"`
	Via       string `json:"via,omitempty"`
	Streams   uint32 `json:"streams"`
	RTTMicros uint32 `json:"rtt_us"`
}

// LinkReport records the links observed by one peer and the time the report arrived.
type LinkReport struct {
	NodeID     string            `json:"node_id"`
	ReceivedAt time.Time         `json:"received_at"`
	Links      []LinkObservation `json:"links"`
}

// Status describes the local mesh at the time of observation.
type Status struct {
	Reports          []LinkReport `json:"node_reports,omitempty"`
	Relay            relay.Stats  `json:"relay"`
	DeviceID         string       `json:"device_id,omitempty"`
	PeerID           string       `json:"peer_id"`
	DirectoryReady   bool         `json:"directory_ready"`
	DirectoryVersion uint64       `json:"directory_version"`
	Routes           []Route      `json:"routes"`
	RelayedStreams   uint64       `json:"relayed_streams"`
	DirectDials      uint64       `json:"direct_dials"`
	RelayDials       uint64       `json:"relay_dials"`
	Failures         uint64       `json:"failures"`
}

// Route describes the selected path and its next-hop latency.
type Route struct {
	Global    bool    `json:"global"`
	RelayOnly bool    `json:"relay_only"`
	Active    uint32  `json:"active"`
	Capacity  uint32  `json:"capacity"`
	LAN       bool    `json:"lan"`
	DeviceID  string  `json:"device_id,omitempty"`
	PeerID    string  `json:"peer_id"`
	Mode      string  `json:"mode"`
	Via       string  `json:"via,omitempty"`
	Streams   int     `json:"streams"`
	RTTMillis float64 `json:"rtt_ms"`
	Retries   int     `json:"retries"`
}

// Status snapshots the local directory, routes and stream counters.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.stats
	s.Relay = n.pool.Stats()
	s.RelayedStreams = s.Relay.Sessions
	s.DeviceID = n.deviceID()
	s.Routes = make([]Route, 0, len(n.members))
	via := map[string]string{}
	streams := map[string]int{}
	for c := range n.streams {
		streams[c.peer.ID]++
		if c.via != "" {
			via[c.peer.ID] = c.via
		}
	}
	for _, id := range slices.Sorted(maps.Keys(n.members)) {
		r := Route{Global: n.members[id].Observed != "", RelayOnly: n.members[id].RelayOnly, Active: n.loads[id].active, Capacity: n.loads[id].capacity, LAN: time.Now().Before(n.lan[n.members[id].DeviceID].Expires), DeviceID: n.members[id].DeviceID, PeerID: id, Mode: "offline", Retries: n.retries[id].count, Streams: streams[id]}
		l := n.links[id]
		if l != nil {
			r.Mode = "direct"
			if l.via != "" {
				r.Mode, r.Via = "relay", l.via
			}
		} else if l = n.links[via[id]]; l != nil {
			r.Mode, r.Via = "relay", via[id]
		}
		if l != nil {
			r.RTTMillis = float64(l.rtt) / float64(time.Millisecond)
			if r.Mode == "direct" {
				r.Streams = max(r.Streams, l.NumStreams())
			}
		}
		s.Routes = append(s.Routes, r)
	}
	return s
}
