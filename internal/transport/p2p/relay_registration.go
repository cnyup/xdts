package p2p

import (
	"context"
	"encoding/json"
	"time"

	"gorm.io/gorm"
)

// RelayRegistration is the liveness recorded by the shared discovery authority.
type RelayRegistration struct {
	Certificate string
	LastSeen    time.Time
	Online      bool
}

// RelayRegistrations reads the dedicated Relay registrations with the database
// clock used to grant their leases. It can run inside the Manager owner without
// calling back into the Manager for authorization.
func (b *Bus) RelayRegistrations(ctx context.Context) (map[string]RelayRegistration, error) {
	registrations := map[string]RelayRegistration{}
	err := b.coordinator.db.WithORM(ctx, func(tx *gorm.DB) error {
		now, err := databaseNow(tx)
		if err != nil {
			return err
		}
		var peers []peerRow
		if err := tx.Select("id", "expires", "certificate", "profile").Find(&peers).Error; err != nil {
			return err
		}
		for _, peer := range peers {
			var principal Principal
			if json.Unmarshal(peer.Profile, &principal) != nil || principal.ID != peer.ID || !principal.RelayOnly || principal.Manager {
				continue
			}
			registrations[peer.ID] = RelayRegistration{
				Certificate: peer.Certificate,
				LastSeen:    time.UnixMilli(peer.Expires - leaseTTL.Milliseconds()).UTC(),
				Online:      peer.Expires > now,
			}
		}
		return nil
	})
	return registrations, err
}
