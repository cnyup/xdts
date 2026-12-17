package p2p

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"gorm.io/gorm"

	"xdts.io/mysql/internal/transport"
)

func (p Principal) authorityFor(r coordinateRequest) (string, error) {
	var pipeline string
	switch r.Action {
	case "subscribe", "unsubscribe", "queue-claim":
		if id, ok := strings.CutPrefix(r.Queue, "node."); ok {
			if id != p.ID && !p.Manager {
				return "", errForbidden
			}
			return id, nil
		}
		pipeline = strings.TrimPrefix(r.Queue, "pipeline.")
	case "resolve":
		words := strings.Split(r.Route, ".")
		if len(words) == 3 && words[0] == "node" {
			return words[1], nil
		}
		if len(words) != 2 || words[0] != "data" && words[0] != "control" {
			return "", errForbidden
		}
		pipeline = words[1]
	case "acquire", "renew", "release":
		pipeline = strings.TrimPrefix(r.Lease.Name, "source.")
	case "recover", "pending", "compact", "controls":
		pipeline = r.Name
	case "validate":
		return "", errInvalid
	default:
		return "", errInvalid
	}
	id := p.Authorities[pipeline]
	if id == "" {
		return "", errForbidden
	}
	return id, nil
}

func (b *Bus) call(ctx context.Context, r coordinateRequest) (coordinateResponse, error) {
	if b.principal.Manager {
		if r.Action == "resolve" && strings.HasPrefix(r.Route, "node.") {
			id, err := b.principal.authorityFor(r)
			if err != nil {
				return coordinateResponse{}, err
			}
			return b.peerCall(ctx, id, r)
		}
		return b.managerCall(ctx, r)
	}
	if err := b.ensureRegistered(ctx); err != nil {
		return coordinateResponse{}, err
	}
	self := b.network.self()
	if r.Action == "inspect" || r.Action == "restore" {
		return b.peerTopology(ctx, r)
	}
	if r.Action == "validate" {
		ticket, err := verifyTicket(b.secret, r.Credential)
		if err != nil {
			return coordinateResponse{}, errForbidden
		}
		queue := coordinateRequest{Action: "queue-claim", Queue: ticket.Queue}
		id, err := self.authorityFor(queue)
		if err != nil {
			return coordinateResponse{}, err
		}
		return b.peerCall(ctx, id, r)
	}
	id, err := self.authorityFor(r)
	if err != nil {
		return coordinateResponse{}, err
	}
	return b.peerCall(ctx, id, r)
}

func (b *Bus) identity() peerIdentity {
	return peerIdentity{ID: b.principal.ID, Session: b.session, Endpoint: b.config.Advertise, Secret: b.secret}
}

func (b *Bus) peerCall(ctx context.Context, id string, r coordinateRequest) (coordinateResponse, error) {
	bounded, cancel := context.WithTimeout(ctx, b.config.PublishTimeout)
	defer cancel()
	r.Session = b.session
	identity := b.identity()
	if id == b.principal.ID && !b.principal.Manager {
		return b.executePeer(bounded, b.network.self(), identity, r, certificateID(b.local.leaf()))
	}
	peer, err := b.networkPeer(bounded, id)
	if err != nil {
		return coordinateResponse{}, transport.ErrUnroutable
	}
	// A Manager carries the network view of the called Node with the request, and the Node
	// installs it before it reads the request, so that it accepts this Manager as the sender.
	var network *networkView
	if b.principal.Manager {
		var err error
		if network, err = b.targetNetwork(bounded, id); err != nil {
			return coordinateResponse{}, err
		}
	}
	return b.client.peerCoordinate(bounded, peer.Endpoint, peer.Certificate, identity, network, r)
}

// executePeer reads durable grants inside the same authority transaction as
// fencing and writes. An installed revocation cannot race an older RPC snapshot.
func (b *Bus) executePeer(ctx context.Context, p Principal, identity peerIdentity, r coordinateRequest, certificate string) (coordinateResponse, error) {
	var out coordinateResponse
	local := b.local.leaf()
	if time.Now().Before(local.NotBefore) || time.Now().After(local.NotAfter) {
		return out, errForbidden
	}
	if identity.ID != p.ID || r.Session != identity.Session || len(r.Session) != 64 {
		return out, errForbidden
	}
	// The certificate of the caller is the one it connected with, never what the request says; a
	// ticket that is made for it names it.
	r.Certificate = certificate
	err := b.peerCoordinator.transaction(ctx, func(tx *gorm.DB, now int64) error {
		var row networkRow
		if err := tx.First(&row, "id = ?", b.principal.ID).Error; err != nil {
			return err
		}
		var view networkView
		if json.Unmarshal(row.Body, &view) != nil {
			return errInvalid
		}
		found := false
		for _, peer := range view.Peers {
			if peer.Principal.ID == identity.ID && peer.Certificate == certificate && peer.Endpoint == identity.Endpoint {
				p = peer.Principal
				found = true
				break
			}
		}
		if !found {
			return errForbidden
		}
		if err := b.checkPeerAuthority(view.Self, p, r); err != nil {
			return err
		}
		registration := coordinateRequest{Action: "register", Session: identity.Session, Endpoint: identity.Endpoint, Secret: identity.Secret, Certificate: certificate}
		if err := b.peerCoordinator.register(tx, now, p, registration); err != nil {
			return err
		}
		return b.peerCoordinator.executeRequest(tx, now, p, r, &out)
	})
	if err == nil && r.Action == "resolve" {
		// A control record is visible to its readers once the transaction that wrote it
		// committed, and not before: they are woken after it.
		if pipeline, ok := strings.CutPrefix(r.Route, "control."); ok {
			b.controlSignals.notify(pipeline)
		}
	}
	return out, err
}

func (b *Bus) checkPeerAuthority(self, p Principal, r coordinateRequest) error {
	if r.Action == "validate" {
		ticket, err := verifyTicket(b.secret, r.Credential)
		if err != nil || ticket.Receiver != b.principal.ID {
			return errForbidden
		}
		id, err := self.authorityFor(coordinateRequest{Action: "queue-claim", Queue: ticket.Queue})
		if err != nil || id != b.principal.ID {
			return errForbidden
		}
	} else if r.Action == "inspect" || r.Action == "restore" {
		for _, spec := range r.Specs {
			if spec.Checkpoint {
				if p.Authorities[spec.Name] != b.principal.ID && !p.Manager {
					return errForbidden
				}
			} else {
				id, err := p.authorityFor(coordinateRequest{Action: "queue-claim", Queue: spec.Name})
				if err != nil || id != b.principal.ID {
					return errForbidden
				}
			}
		}
	} else {
		id, err := p.authorityFor(r)
		if err != nil || id != b.principal.ID {
			return errForbidden
		}
	}
	return nil
}

func (b *Bus) peerTopology(ctx context.Context, r coordinateRequest) (coordinateResponse, error) {
	var out coordinateResponse
	self := b.network.self()
	for _, spec := range r.Specs {
		id := self.Authorities[spec.Name]
		if !spec.Checkpoint {
			var err error
			id, err = self.authorityFor(coordinateRequest{Action: "queue-claim", Queue: spec.Name})
			if err != nil {
				return out, err
			}
		}
		request := r
		request.Specs = []transport.QueueSpec{spec}
		response, err := b.peerCall(ctx, id, request)
		if err != nil {
			return out, err
		}
		out.Health = append(out.Health, response.Health...)
	}
	return out, nil
}
