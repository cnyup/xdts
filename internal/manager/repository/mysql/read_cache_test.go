package mysql

import (
	"context"
	"errors"
	"testing"
	"uuid"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"

	"xdts.io/mysql/internal/manager/state"
)

type readCacheDB struct {
	*gorm.DB
	writes int
}

func (d *readCacheDB) WithORM(ctx context.Context, op func(*gorm.DB) error) error {
	return op(d.WithContext(ctx))
}

func (d *readCacheDB) Transaction(context.Context, func(*gorm.DB) error) error {
	d.writes++
	return errors.New("write path invoked")
}

func (d *readCacheDB) Close() error { return nil }

func TestCommittedMirrorRead(t *testing.T) {
	schema.RegisterSerializer("xdts_uuid", uuidSerializer{})
	db, err := gorm.Open(sqlite.Open(":memory:"))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	row := managerLockRow{ID: uuid.NewV7(), RecordKey: "manager", Sequence: 1, Version: 7}
	if err := db.AutoMigrate(&row); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	store := &readCacheDB{DB: db}
	mirror := &state.State{}
	r := &Repository{db: store, loaded: true, cacheValid: true, cacheOwner: mirror, cacheVersion: 7}
	if version, err := r.ReadState(t.Context(), mirror); err != nil || version != 7 || store.writes != 0 {
		t.Fatalf("cache hit: version=%d err=%v writes=%d", version, err, store.writes)
	}
	if err := db.Model(&managerLockRow{}).Where("record_key = ?", "manager").Update("version", 8).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadState(t.Context(), mirror); err == nil || store.writes != 1 {
		t.Fatal("stale mirror served instead of refreshing under lock")
	}
}
