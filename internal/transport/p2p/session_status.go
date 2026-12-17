package p2p

import (
	"cmp"
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"gorm.io/gorm"
)

// PeerDescriptor describes an authorized identity independently of its dial
// addresses. SPKI is a public-key fingerprint, never a certificate or secret.
type PeerDescriptor struct {
	ID        string   `json:"id"`
	Manager   bool     `json:"manager"`
	SPKI      string   `json:"spki"`
	Addresses []string `json:"addresses"`
	Revision  uint64   `json:"revision"`
}

// ConnectionStatus is a local physical connection observation, not proof of
// application liveness, a committed session, or Pipeline readiness. PeerIDs are
// credential matches in the current directory, not an authenticated Hello ID.
type ConnectionStatus struct {
	ID            string    `json:"id"`
	Direction     string    `json:"direction"`
	State         string    `json:"state"`
	LocalAddress  string    `json:"local_address"`
	RemoteAddress string    `json:"remote_address"`
	Endpoint      string    `json:"endpoint"`
	SPKI          string    `json:"spki"`
	PeerIDs       []string  `json:"peer_ids"`
	IdentityState string    `json:"identity_state"`
	TLSGeneration uint64    `json:"tls_generation"`
	OpenedAt      time.Time `json:"opened_at"`
	Retired       bool      `json:"retired"`
	ActiveCalls   int       `json:"active_calls"`
}

// TransportStatus is an independent, best-effort local diagnostic snapshot.
// Directory and socket observations are not one atomic authorization decision.
// It deliberately carries no business session, ticket, token or private key.
type TransportStatus struct {
	PeerID           string             `json:"peer_id"`
	Mode             string             `json:"mode"`
	DirectoryReady   bool               `json:"directory_ready"`
	DirectoryVersion uint64             `json:"directory_version"`
	Peers            []PeerDescriptor   `json:"peers"`
	Connections      []ConnectionStatus `json:"connections"`
	Sessions         []SessionStatus    `json:"sessions"`
}

// TransportStatus returns the local committed directory and physical sockets.
// It does not contact another peer, refresh a lease, or expose a network API.
// The context bounds a Manager's read of its owner-provided grants and database.
func (b *Bus) TransportStatus(ctx context.Context) (TransportStatus, error) {
	out := TransportStatus{PeerID: b.principal.ID, Mode: "rpc", Peers: []PeerDescriptor{}, Connections: []ConnectionStatus{}}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	directory, ready, err := b.diagnosticDirectory(bounded)
	if err != nil {
		return out, err
	}
	out.DirectoryReady, out.DirectoryVersion = ready, directory.view.Version
	if b.sessions != nil {
		out.Sessions, err = b.sessions.snapshot(bounded)
		if err != nil {
			return out, err
		}
	}
	for _, peer := range directory.view.Peers {
		out.Peers = append(out.Peers, PeerDescriptor{ID: peer.Principal.ID, Manager: peer.Principal.Manager, SPKI: peer.Certificate, Addresses: []string{peer.Endpoint}, Revision: peer.Principal.Revision})
	}
	slices.SortFunc(out.Peers, func(a, b PeerDescriptor) int { return cmp.Compare(a.ID, b.ID) })
	out.Connections = append(out.Connections, b.inboundStatus()...)
	if b.client != nil {
		out.Connections = append(out.Connections, b.client.connectionStatus()...)
	}
	for i := range out.Connections {
		conn := &out.Connections[i]
		conn.PeerIDs = directory.identities(conn.SPKI)
		switch {
		case conn.State == "pending":
			conn.IdentityState = "unverified"
		case conn.State == "enrollment":
			conn.IdentityState = "anonymous"
		case len(conn.PeerIDs) == 0:
			conn.IdentityState = "not_in_directory"
		case len(conn.PeerIDs) == 1:
			conn.IdentityState = "credential_match"
		default:
			conn.IdentityState = "ambiguous_credential"
		}
	}
	slices.SortFunc(out.Connections, func(a, b ConnectionStatus) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}

func (b *Bus) diagnosticDirectory(ctx context.Context) (peerDirectory, bool, error) {
	if !b.principal.Manager {
		if b.network == nil {
			return peerDirectory{}, false, nil
		}
		b.network.lock.RLock()
		defer b.network.lock.RUnlock()
		// The directory is immutable; its storage stays alive after replacement.
		return b.network.directory, b.network.ready, nil
	}
	b.lock.Lock()
	provider := b.directoryProvider
	b.lock.Unlock()
	if provider == nil {
		return peerDirectory{}, false, nil
	}
	grants, err := provider(ctx)
	if err != nil {
		return peerDirectory{}, false, err
	}
	self := b.principal.clone()
	self.Directory = grants
	var reply coordinateResponse
	err = b.coordinator.db.Transaction(ctx, func(tx *gorm.DB) error {
		now, err := databaseNow(tx)
		if err != nil {
			return err
		}
		return b.coordinator.network(tx, now, self, &reply)
	})
	if err != nil {
		return peerDirectory{}, false, err
	}
	view := *reply.Network
	directory, err := newPeerDirectory(view)
	return directory, err == nil, err
}

func (b *Bus) inboundStatus() []ConnectionStatus {
	type observation struct {
		conn  *trackedConn
		entry connectionEntry
	}
	b.connections.lock.Lock()
	entries := make([]observation, 0, len(b.connections.entries))
	for conn, entry := range b.connections.entries {
		entries = append(entries, observation{conn: conn, entry: *entry})
	}
	b.connections.lock.Unlock()
	out := make([]ConnectionStatus, 0, len(entries))
	for _, observed := range entries {
		entry := observed.entry
		state := "pending"
		if entry.established {
			state = "tls_established"
		}
		if entry.anonymous {
			state = "enrollment"
		}
		out = append(out, ConnectionStatus{ID: fmt.Sprintf("inbound-%d", entry.id), Direction: "inbound", State: state, LocalAddress: addressString(observed.conn.LocalAddr()), RemoteAddress: addressString(observed.conn.RemoteAddr()), SPKI: entry.peer, TLSGeneration: entry.tlsGeneration, OpenedAt: entry.openedAt})
	}
	return out
}

func (c *rpcClient) connectionStatus() []ConnectionStatus {
	type observation struct {
		conn     *clientConn
		endpoint string
		retired  bool
		active   int
	}
	c.lock.Lock()
	connections := make([]observation, 0, len(c.held))
	for conn, endpoint := range c.held {
		connections = append(connections, observation{conn: conn, endpoint: endpoint, retired: conn.retired, active: conn.active})
	}
	c.lock.Unlock()
	var out []ConnectionStatus
	for _, observed := range connections {
		conn := observed.conn
		conn.info.lock.Lock()
		for id, physical := range conn.info.connections {
			physical.ID = fmt.Sprintf("outbound-%d-%d", conn.id, id)
			physical.Endpoint, physical.TLSGeneration = observed.endpoint, conn.generation
			physical.Retired, physical.ActiveCalls = observed.retired, observed.active
			out = append(out, physical)
		}
		conn.info.lock.Unlock()
	}
	return out
}

// observedClientConn reports only closure, not payloads. Physical generations
// are removed independently: a late close cannot erase a reconnected socket.
type observedClientConn struct {
	net.Conn
	info *connInfo
	id   uint64
	once sync.Once
}

// Close closes the connection and removes it from client diagnostics.
func (c *observedClientConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		c.info.lock.Lock()
		delete(c.info.connections, c.id)
		c.info.lock.Unlock()
	})
	return err
}

func addressString(address net.Addr) string {
	if address == nil {
		return ""
	}
	return address.String()
}
