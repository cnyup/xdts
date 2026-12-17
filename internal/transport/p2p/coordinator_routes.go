package p2p

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"gorm.io/gorm"

	"xdts.io/mysql/internal/transport"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

func (c *Coordinator) binding(tx *gorm.DB, now int64, p Principal, peer peerRow, r coordinateRequest, out *coordinateResponse) error {
	if r.Action != "unsubscribe" && !p.allowsQueue(r.Queue) {
		return errForbidden
	}
	id := digest([]byte(r.Queue + "/" + p.ID))
	if r.Action == "unsubscribe" {
		if err := tx.Where("id = ? AND session = ?", id, peer.Session).Delete(&bindingRow{}).Error; err != nil {
			return err
		}
		return tx.Model(&leaseRow{}).Where("name = ? AND peer = ? AND session = ?", "queue."+r.Queue, p.ID, peer.Session).Update("expires", int64(0)).Error
	}
	if r.Action == "subscribe" {
		expected := []string{"manager.#"}
		if !p.Manager {
			expected = []string{"data." + strings.TrimPrefix(r.Queue, "pipeline.")}
			if r.Queue == "node."+p.ID {
				expected = []string{"node." + p.ID + ".#", "control.#"}
			}
		}
		if !slices.Equal(r.Keys, expected) {
			return errForbidden
		}
		keys, err := json.Marshal(r.Keys)
		if err != nil {
			return err
		}
		if err := tx.Save(&bindingRow{ID: id, Queue: r.Queue, Peer: p.ID, Session: peer.Session, Keys: keys, Expires: now + leaseTTL.Milliseconds()}).Error; err != nil {
			return err
		}
		if !p.Manager && r.Queue == "node."+p.ID {
			for _, pipeline := range p.Pipelines {
				if _, err := c.reader(tx, p.ID, pipeline); err != nil {
					return err
				}
			}
		}
		if pipeline, ok := strings.CutPrefix(r.Queue, "pipeline."); ok {
			if _, err := c.reader(tx, p.ID, pipeline); err != nil {
				return err
			}
		}
	}
	if r.Action == "queue-claim" {
		result := tx.Model(&bindingRow{}).Where("id = ? AND session = ?", id, peer.Session).Update("expires", now+leaseTTL.Milliseconds())
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return transport.ErrUnroutable
		}
	}
	owner, err := c.queueOwner(tx, now, r.Queue)
	if err != nil {
		return err
	}
	out.Owner = owner.Peer == p.ID && owner.Session == peer.Session
	out.Lease = owner.token()
	if out.Owner {
		return tx.Model(&owner).Update("expires", now+leaseTTL.Milliseconds()).Error
	}
	return nil
}

func (c *Coordinator) queueOwner(tx *gorm.DB, now int64, name string) (leaseRow, error) {
	var row leaseRow
	err := tx.First(&row, "name = ?", "queue."+name).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return row, err
	}
	if row.Expires > now {
		var count int64
		if err := tx.Model(&bindingRow{}).Joins("JOIN xdts_p2p_peer ON xdts_p2p_peer.id = xdts_p2p_binding.peer AND xdts_p2p_peer.session = xdts_p2p_binding.session").Where("xdts_p2p_binding.queue = ? AND xdts_p2p_binding.peer = ? AND xdts_p2p_binding.session = ? AND xdts_p2p_peer.expires > ? AND xdts_p2p_binding.expires > ?", name, row.Peer, row.Session, now, now).Count(&count).Error; err != nil {
			return row, err
		}
		if count > 0 {
			return row, nil
		}
	}
	var binding bindingRow
	err = tx.Model(&bindingRow{}).Joins("JOIN xdts_p2p_peer ON xdts_p2p_peer.id = xdts_p2p_binding.peer AND xdts_p2p_peer.session = xdts_p2p_binding.session").Where("xdts_p2p_binding.queue = ? AND xdts_p2p_peer.expires > ? AND xdts_p2p_binding.expires > ?", name, now, now).Order("xdts_p2p_binding.peer").First(&binding).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return leaseRow{}, transport.ErrUnroutable
	}
	if err != nil {
		return row, err
	}
	id, err := newSecret()
	if err != nil {
		return row, err
	}
	row = leaseRow{Name: "queue." + name, ID: id, Peer: binding.Peer, Session: binding.Session, Generation: row.Generation + 1, Expires: now + leaseTTL.Milliseconds()}
	return row, tx.Save(&row).Error
}

func (c *Coordinator) resolve(tx *gorm.DB, now int64, p Principal, peer peerRow, r coordinateRequest, out *coordinateResponse) error {
	if !p.allowsRoute(r.Route) {
		return errForbidden
	}
	if len(r.Digest) != 64 || r.Size <= 0 || r.Size > int64(transport.MaxMessageSize) {
		return errInvalid
	}
	if r.Lease.Name != "" {
		if _, err := c.checkedLease(tx, now, peer, r.Lease); err != nil {
			return err
		}
		if r.Lease.Name != "source."+strings.TrimPrefix(strings.TrimPrefix(r.Route, "data."), "control.") {
			return errForbidden
		}
	}
	if pipeline, ok := strings.CutPrefix(r.Route, "control."); ok {
		return c.appendControl(tx, pipeline, p, r)
	}
	var bindings []bindingRow
	if err := tx.Where("expires > ?", now).Find(&bindings).Error; err != nil {
		return err
	}
	queues := map[string]bool{}
	for _, binding := range bindings {
		var keys []string
		if json.Unmarshal(binding.Keys, &keys) != nil {
			return errors.New("invalid persisted P2P binding")
		}
		for _, key := range keys {
			if topicMatch(key, r.Route) {
				queues[binding.Queue] = true
				break
			}
		}
	}
	names := make([]string, 0, len(queues))
	for name := range queues {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, queue := range names {
		owner, err := c.queueOwner(tx, now, queue)
		if errors.Is(err, transport.ErrUnroutable) {
			continue
		}
		if err != nil {
			return err
		}
		var receiver peerRow
		if err := tx.First(&receiver, "id = ? AND session = ? AND expires > ?", owner.Peer, owner.Session, now).Error; err != nil {
			return err
		}
		if !validEndpoint(receiver.Endpoint) {
			return errors.New("invalid persisted P2P TLS endpoint")
		}
		ticket := deliveryTicket{Sender: p.ID, Certificate: r.Certificate, Receiver: receiver.ID, Session: receiver.Session, Queue: queue, Route: r.Route, Digest: r.Digest, Size: r.Size, Expires: now + 10_000, Fence: owner.token(), SourceLease: r.Lease}
		signed, err := ticket.sign(receiver.Secret)
		if err != nil {
			return err
		}
		out.Tickets = append(out.Tickets, signedTicket{Endpoint: receiver.Endpoint, Certificate: receiver.Certificate, Ticket: signed})
	}
	if len(out.Tickets) == 0 {
		return transport.ErrUnroutable
	}
	return nil
}

func (c *Coordinator) validateDelivery(tx *gorm.DB, now int64, p Principal, peer peerRow, r coordinateRequest) error {
	ticket, err := verifyTicket(peer.Secret, r.Credential)
	if err != nil || ticket.Receiver != p.ID || ticket.Session != peer.Session || ticket.Expires <= now || !p.allowsQueue(ticket.Queue) {
		return errForbidden
	}
	if _, err := c.checkedLease(tx, now, peer, ticket.Fence); err != nil {
		return err
	}
	if ticket.SourceLease.Name != "" {
		var sender peerRow
		if err := tx.First(&sender, "id = ? AND expires > ?", ticket.Sender, now).Error; err != nil {
			return transport.ErrLeaseLost
		}
		if _, err := c.checkedLease(tx, now, sender, ticket.SourceLease); err != nil {
			return err
		}
	}
	return nil
}

func (c *Coordinator) sourceLease(tx *gorm.DB, now int64, p Principal, peer peerRow, r coordinateRequest, out *coordinateResponse) error {
	pipeline, ok := strings.CutPrefix(r.Lease.Name, "source.")
	if !ok || !metav1.ValidID(pipeline) || !slices.Contains(p.SelectPipelines, pipeline) || len(r.Lease.ID) != 64 {
		return errForbidden
	}
	var row leaseRow
	if r.Action == "acquire" {
		if !slices.Contains(p.LeasePipelines, pipeline) {
			return errForbidden
		}
		err := tx.First(&row, "name = ?", r.Lease.Name).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if row.Expires > now {
			if row.Peer != p.ID || row.Session != peer.Session || row.ID != r.Lease.ID {
				return transport.ErrLeaseHeld
			}
		} else {
			if row.ID == r.Lease.ID {
				return transport.ErrLeaseLost
			}
			row = leaseRow{Name: r.Lease.Name, ID: r.Lease.ID, Peer: p.ID, Session: peer.Session, Generation: row.Generation + 1}
		}
	} else {
		var err error
		row, err = c.checkedLease(tx, now, peer, r.Lease)
		if err != nil {
			return err
		}
	}
	row.Expires = now + leaseTTL.Milliseconds()
	if r.Action == "release" {
		row.Expires = 0
	}
	out.Lease = row.token()
	return tx.Save(&row).Error
}

func topicMatch(pattern, key string) bool {
	left, right := strings.Split(pattern, "."), strings.Split(key, ".")
	for i, word := range left {
		if word == "#" {
			return i == len(left)-1
		}
		if i >= len(right) || word != "*" && word != right[i] {
			return false
		}
	}
	return len(left) == len(right)
}
