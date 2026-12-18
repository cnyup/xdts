package store

import (
	"gorm.io/gorm"
	"xdts.io/mysql/internal/credential"
)

// The marker and the previous generation's snapshots change atomically.
// After the migration a plaintext value can never masquerade as a snapshot.
func (s *Runtime) encryptRuntime(tx *gorm.DB) error {
	if err := tx.Exec("CREATE TABLE IF NOT EXISTS runtime_key (version INTEGER PRIMARY KEY, proof BLOB NOT NULL)").Error; err != nil {
		return err
	}
	var rows []struct {
		Version int
		Proof   []byte
	}
	if err := tx.Table("runtime_key").Limit(1).Find(&rows).Error; err != nil {
		return err
	}
	if len(rows) > 0 {
		if rows[0].Version != 1 {
			return credential.ErrAuthentication
		}
		_, err := s.key.Open("runtime/check", rows[0].Proof)
		return err
	}
	var ids []string
	if err := tx.Model(&snapshotRow{}).Pluck("id", &ids).Error; err != nil {
		return err
	}
	for _, id := range ids {
		data, _, err := readSnapshot(tx, id)
		if err != nil {
			return err
		}
		if err = writeSnapshot(tx, id, s.key.Seal("runtime/data/"+id, data)); err != nil {
			return err
		}
	}
	return tx.Exec("INSERT INTO runtime_key(version,proof) VALUES(1,?)", s.key.Seal("runtime/check", nil)).Error
}
