package p2p

import (
	"log/slog"
	"time"

	"gorm.io/gorm"
	"xdts.io/mysql/internal/mesh"
)

type discoveryRow struct {
	DeviceID string `gorm:"primaryKey"`
	Address  string
	Expires  time.Time
}

// TableName returns the local peer discovery cache table.
func (discoveryRow) TableName() string { return "discovery_cache" }

func (b *Bus) discover() {
	if b.network == nil {
		b.mesh.DiscoverLAN(b.ctx, b.config.Listen, nil)
		return
	}
	db := b.network.db
	var hints []discoveryRow
	err := db.WithORM(b.ctx, func(tx *gorm.DB) error {
		return tx.Where("expires > ?", time.Now().UTC()).Find(&hints).Error
	})
	if err == nil {
		for _, h := range hints {
			b.mesh.Remember(mesh.Hint(h))
		}
	}
	b.mesh.DiscoverLAN(b.ctx, b.config.Listen, func(h mesh.Hint) {
		h.Expires = h.Expires.UTC()
		err := db.Transaction(b.ctx, func(tx *gorm.DB) error {
			if err := tx.Where("expires <= ?", time.Now().UTC()).Delete(&discoveryRow{}).Error; err != nil {
				return err
			}
			row := discoveryRow(h)
			return tx.Save(&row).Error
		})
		if err != nil && b.ctx.Err() == nil {
			slog.Warn("LAN cache update failed", slog.String("error_code", "DISCOVERY_CACHE"))
		}
	})
}
