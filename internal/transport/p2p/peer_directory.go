package p2p

import (
	"encoding/hex"
	"slices"

	"xdts.io/mysql/internal/mesh"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// peerDirectory is an immutable index of one committed authorization view. It
// owns its input; lookup results are copies, not references into the authority.
// A credential can name several Manager incarnations, so it is not a Peer ID.
type peerDirectory struct {
	view          networkView
	byID          map[string]int
	byCertificate map[string][]int
}

func (peer networkPeer) valid() bool {
	if !metav1.ValidID(peer.Principal.ID) || !validEndpoint(peer.Endpoint) || len(peer.Certificate) != 64 {
		return false
	}
	_, err := hex.DecodeString(peer.Certificate)
	return err == nil
}

func (d peerDirectory) peer(id string) (networkPeer, bool) {
	index, ok := d.byID[id]
	if !ok {
		return networkPeer{}, false
	}
	peer := d.view.Peers[index]
	peer.Principal = peer.Principal.clone()
	return peer, true
}

func (d peerDirectory) managerCertificate(certificate string) bool {
	for _, index := range d.byCertificate[certificate] {
		if d.view.Peers[index].Principal.Manager {
			return true
		}
	}
	return false
}

// identities lists credential matches only. Neither a unique match nor the
// diagnostic caller is allowed to bypass request-level authorization.
func (d peerDirectory) identities(certificate string) []string {
	ids := make([]string, 0, len(d.byCertificate[certificate]))
	for _, index := range d.byCertificate[certificate] {
		ids = append(ids, d.view.Peers[index].Principal.ID)
	}
	slices.Sort(ids)
	return ids
}

func newPeerDirectory(view networkView) (peerDirectory, error) {
	d := peerDirectory{
		view:          networkView{Members: slices.Clone(view.Members), Version: view.Version, Self: view.Self.clone()},
		byID:          make(map[string]int, len(view.Peers)),
		byCertificate: make(map[string][]int),
	}
	devices := map[string]bool{}
	seen := make(map[string]bool, len(view.Members))
	for _, p := range view.Members {
		if devices[p.DeviceID] || !mesh.ValidDeviceID(p.DeviceID) || seen[p.ID] || !metav1.ValidID(p.ID) || !validEndpoint("tls://"+p.Address) || len(p.Fingerprint) != 64 {
			return peerDirectory{}, errInvalid
		}
		if _, err := hex.DecodeString(p.Fingerprint); err != nil {
			return peerDirectory{}, errInvalid
		}
		devices[p.DeviceID] = true
		seen[p.ID] = true
	}
	for _, peer := range view.Peers {
		if !peer.valid() {
			return peerDirectory{}, errInvalid
		}
		if _, exists := d.byID[peer.Principal.ID]; exists {
			return peerDirectory{}, errInvalid
		}
		peer.Principal = peer.Principal.clone()
		index := len(d.view.Peers)
		d.byID[peer.Principal.ID] = index
		d.byCertificate[peer.Certificate] = append(d.byCertificate[peer.Certificate], index)
		d.view.Peers = append(d.view.Peers, peer)
	}
	return d, nil
}
