package mysql

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"time"
	"uuid"

	statemodel "xdts.io/mysql/internal/manager/state"

	driver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type schemaLocker interface {
	WithSchemaLock(context.Context, func(*gorm.DB) error) error
}

// This row coordinates state transactions, not manager process roles. It is
// deliberately outside the domain snapshot/diff registry.
type managerLockRow struct {
	RowBase
	Version          uint64     `gorm:"not null"`
	MaintenanceOwner string     `gorm:"type:varbinary(80);not null;default:''"`
	MaintenanceUntil *time.Time `gorm:"precision:6"`
}

// TableName selects the table for transaction versions and maintenance claims.
func (*managerLockRow) TableName() string { return "xdts_manager_lock" }

const managerMaintenanceTTL = 4 * time.Second

// Do not log the driver message: it may contain SQL or business values.
func stateFailure(stage string, err error) error {
	kind, code := "storage", uint16(0)
	var sqlErr *driver.MySQLError
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		kind = "timeout"
	case errors.Is(err, context.Canceled):
		kind = "cancelled"
	case errors.As(err, &sqlErr):
		kind, code = "mysql", sqlErr.Number
	}
	slog.Error("manager state operation failed", "stage", stage, "category", kind, "mysql_code", code)
	return errors.New("manager atomic state transaction failed")
}

// WithState runs one owner operation against the newest committed database
// state. Load and Save invoked by the callback use this exact transaction.
// The caller owns destination and restores its working mirror on any error.
func (r *Repository) WithState(ctx context.Context, destination *statemodel.State, operation func() error) error {
	_, err := r.withState(ctx, destination, operation, false)
	return err
}

// ReadState refreshes the owner's mirror and returns its committed database
// version. The transaction can replace destination on a cache miss but cannot
// edit its previous contents, so a shallow restore suffices on failure.
func (r *Repository) ReadState(ctx context.Context, destination *statemodel.State) (uint64, error) {
	// The single owner never mutates its mirror concurrently. On a cache hit
	// the committed version SELECT is the read's linearization point; a miss
	// still needs the coordination lock for the multi-table refresh.
	if destination != nil && r.active == nil && r.boundTx == nil && r.cacheValid && r.loaded && r.cacheOwner == destination {
		var lock managerLockRow
		err := r.db.WithORM(ctx, func(db *gorm.DB) error {
			return db.Where("record_key = ?", "manager").Take(&lock).Error
		})
		if err != nil {
			return 0, stateFailure("read_version", err)
		}
		if lock.RecordKey == "manager" && lock.ID != uuid.Nil() && lock.Sequence == 1 && lock.Version == r.cacheVersion {
			return lock.Version, nil
		}
	}
	before := *destination
	if err := r.WithState(ctx, destination, func() error { return nil }); err != nil {
		*destination = before
		return 0, err
	}
	return r.cacheVersion, nil
}

// WithBackgroundState claims only the periodic maintenance task. Other
// instances skip before loading domain tables; all HTTP/report transactions
// remain available through WithState regardless of this short claim.
func (r *Repository) WithBackgroundState(ctx context.Context, destination *statemodel.State, operation func() error) (bool, error) {
	return r.withState(ctx, destination, operation, true)
}

func (r *Repository) withState(ctx context.Context, destination *statemodel.State, operation func() error, background bool) (bool, error) {
	if destination == nil || operation == nil {
		return false, errors.New("manager atomic state operation is required")
	}
	if r.active != nil || r.boundTx != nil {
		return false, errors.New("manager atomic state scopes cannot be nested")
	}
	if r.instanceID == "" {
		r.instanceID = uuid.NewV7().String()
	}
	var working *Repository
	var version uint64
	err := r.db.Transaction(ctx, func(tx *gorm.DB) error {
		candidate := managerLockRow{ID: uuid.NewV7(), RecordKey: "manager", Sequence: 1}
		if err := tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "record_key"}}, DoNothing: true}).Create(&candidate).Error; err != nil {
			return err
		}
		// A conflicting insert leaves candidate.ID populated. Reusing it for
		// Take would silently add that unrelated primary key to the predicate.
		var lock managerLockRow
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("record_key = ?", "manager").Take(&lock).Error; err != nil {
			return err
		}
		if lock.RecordKey != "manager" || lock.ID == uuid.Nil() || lock.Sequence != 1 {
			return errors.New("invalid manager transaction lock row")
		}
		if background {
			var databaseNow time.Time
			if err := tx.Raw("SELECT UTC_TIMESTAMP(6)").Scan(&databaseNow).Error; err != nil {
				return err
			}
			invalidUntil := lock.MaintenanceUntil != nil && (lock.MaintenanceUntil.Year() < 1000 || lock.MaintenanceUntil.Year() > 9999)
			if databaseNow.Year() < 1000 || databaseNow.Year() > 9999 || invalidUntil || lock.MaintenanceOwner != "" && (!statemodel.ValidUUID(lock.MaintenanceOwner) || lock.MaintenanceUntil == nil) || lock.MaintenanceOwner == "" && lock.MaintenanceUntil != nil {
				return errors.New("invalid manager maintenance claim")
			}
			if lock.MaintenanceOwner != "" && lock.MaintenanceOwner != r.instanceID && databaseNow.Before(*lock.MaintenanceUntil) {
				return nil
			}
			// This update is deliberately independent of the domain version:
			// periodic renewal must not invalidate every manager's state cache.
			until := databaseNow.UTC().Add(managerMaintenanceTTL)
			updated := tx.Model(&managerLockRow{}).Where("record_key = ?", "manager").Updates(map[string]any{
				"maintenance_owner": r.instanceID, "maintenance_until": until,
			})
			if updated.Error != nil {
				return updated.Error
			}
		}
		version = lock.Version
		working = &Repository{key: r.key, db: r.db, shared: r.shared, boundTx: tx, metricCache: r.metricCache}
		if r.cacheValid && r.cacheOwner == destination && r.cacheVersion == version && r.loaded {
			working.committed, working.loaded = r.committed, true
			working.found = destination.Schema != 0
		} else {
			var latest statemodel.State
			found, err := working.Load("manager", &latest)
			if err != nil {
				return err
			}
			*destination, working.found = latest, found
		}
		working.preloaded = destination
		r.active = working
		defer func() { r.active = nil }()
		if err := operation(); err != nil {
			return err
		}
		if working.writeOccurred {
			if version == math.MaxUint64 {
				return errors.New("manager database version exhausted")
			}
			updated := tx.Model(&managerLockRow{}).Where("record_key = ? AND version = ?", "manager", version).Update("version", version+1)
			if updated.Error != nil {
				return updated.Error
			}
			if updated.RowsAffected != 1 {
				return errors.New("manager database version changed unexpectedly")
			}
			version++
		}
		return nil
	})
	if err != nil {
		r.cacheValid, r.loaded = false, false
		r.committed, r.cacheOwner = nil, nil
		return false, stateFailure("transaction", err)
	}
	if working == nil {
		return false, nil
	}
	r.committed, r.loaded = working.committed, working.loaded
	r.cacheVersion, r.cacheValid, r.cacheOwner = version, true, destination
	return true, nil
}
