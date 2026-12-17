package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// ErrSchemaBusy indicates that schema migration could not acquire its bounded lock.
var ErrSchemaBusy = errors.New("manager schema migration is busy")

// SharedMySQL holds no process-wide ownership lease. Each operation uses
// a bounded pooled connection; the manager repository serializes state changes
// through its transaction-scoped lock row. A background probe on a connection
// of its own, started by the first CheckOwnership, keeps the verdict that
// CheckOwnership reports.
type SharedMySQL struct {
	db      *sql.DB
	probeDB *sql.DB
	health  *databaseMonitor
	orm     *gorm.DB
}

// WithORM lends a context-bound ORM handle for the duration of operation.
func (s *SharedMySQL) WithORM(ctx context.Context, operation func(*gorm.DB) error) error {
	if operation == nil {
		return errors.New("manager database operation is required")
	}
	return operation(s.orm.WithContext(ctx))
}

// Transaction runs operation in a read-committed database transaction.
func (s *SharedMySQL) Transaction(ctx context.Context, operation func(*gorm.DB) error) error {
	if operation == nil {
		return errors.New("manager database operation is required")
	}
	return s.orm.WithContext(ctx).Transaction(operation, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

// CheckOwnership reports whether the background probe considers the database
// usable. The first call starts the probe; a store that is never asked, such as
// the one the P2P coordinator opens, does not probe. It never touches the
// database itself, so request paths may call it as often as they like, and it
// fails only after several probes in a row have failed.
func (s *SharedMySQL) CheckOwnership(context.Context) error {
	s.health.ensureStarted()
	return s.health.check()
}

// WithSchemaLock serializes DDL only. The temporary named lock is held on the
// dedicated migration connection and always released before returning it.
func (s *SharedMySQL) WithSchemaLock(ctx context.Context, operation func(*gorm.DB) error) (result error) {
	if operation == nil {
		return errors.New("manager database operation is required")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return errors.New("reserve manager migration connection failed")
	}
	defer conn.Close()
	var database string
	var lowerCaseNames int
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE(), @@lower_case_table_names").Scan(&database, &lowerCaseNames); err != nil || database == "" {
		return errors.New("resolve manager migration database failed")
	}
	name := mysqlSchemaLockName(database, lowerCaseNames != 0)
	for {
		if ctx.Err() != nil {
			return ErrSchemaBusy
		}
		var locked sql.NullInt64
		err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 1)", name).Scan(&locked)
		if err != nil || !locked.Valid {
			// A lost response leaves acquisition uncertain. Returning this
			// physical connection to the pool could retain the migration lock.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			if ctx.Err() != nil {
				return ErrSchemaBusy
			}
			return errors.New("acquire manager migration lock failed")
		}
		if locked.Int64 == 1 {
			break
		}
		if locked.Int64 != 0 {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			return errors.New("acquire manager migration lock failed")
		}
	}
	defer func() {
		bounded, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var released sql.NullInt64
		if err := conn.QueryRowContext(bounded, "SELECT RELEASE_LOCK(?)", name).Scan(&released); err != nil || !released.Valid || released.Int64 != 1 {
			// A pool must never retain a connection still holding an advisory lock.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			result = errors.Join(result, errors.New("release manager migration lock failed"))
		}
	}()
	if ctx.Err() != nil {
		return ErrSchemaBusy
	}
	orm, err := gorm.Open(gormmysql.New(gormmysql.Config{Conn: conn, SkipInitializeWithVersion: true}), &gorm.Config{
		SkipDefaultTransaction: true, DisableAutomaticPing: true, Logger: logger.Discard,
	})
	if err != nil {
		return errors.New("initialize manager migration ORM failed")
	}
	return operation(orm.WithContext(ctx))
}

// Close stops the background probe and releases both database pools.
func (s *SharedMySQL) Close() error {
	s.health.close()
	return errors.Join(s.probeDB.Close(), s.db.Close())
}

func mysqlSchemaLockName(database string, caseInsensitive bool) string {
	if caseInsensitive {
		database = strings.ToLower(database)
	}
	hash := sha256.Sum256([]byte(database))
	// MySQL limits named locks to 64 characters.
	return "xdts.schema." + hex.EncodeToString(hash[:24])
}

// OpenSharedMySQL opens bounded pooled connections for shared manager storage.
func OpenSharedMySQL(dsn string) (*SharedMySQL, error) {
	cfg, err := sharedMySQLConfig(dsn)
	if err != nil {
		return nil, err
	}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, errors.New("initialize manager database connector failed")
	}
	return openSharedMySQL(connector, databaseProbeInterval, databaseProbeTimeout, databaseFailureLimit)
}

// openSharedMySQL creates the pools. The first CheckOwnership starts the background probe.
func openSharedMySQL(connector driver.Connector, probeInterval, probeTimeout time.Duration, failureLimit int) (*SharedMySQL, error) {
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(20 * time.Second)
	db.SetConnMaxLifetime(5 * time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, errors.New("connect manager database failed")
	}
	orm, err := gorm.Open(gormmysql.New(gormmysql.Config{Conn: db, SkipInitializeWithVersion: true}), &gorm.Config{
		SkipDefaultTransaction: true, DisableAutomaticPing: true, Logger: logger.Discard,
	})
	if err != nil {
		_ = db.Close()
		return nil, errors.New("initialize manager database ORM failed")
	}
	// The probe gets a connection of its own. Taken from the pool above, it would
	// wait behind busy transactions and report a healthy but busy database as
	// down.
	probeDB := sql.OpenDB(connector)
	probeDB.SetMaxOpenConns(1)
	probeDB.SetMaxIdleConns(1)
	probeDB.SetConnMaxLifetime(5 * time.Minute)
	health := newDatabaseMonitor(probeDB.PingContext, probeInterval, probeTimeout, failureLimit)
	return &SharedMySQL{db: db, probeDB: probeDB, health: health, orm: orm}, nil
}

func sharedMySQLConfig(dsn string) (*mysql.Config, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || strings.TrimSpace(cfg.DBName) == "" || strings.TrimSpace(cfg.User) == "" {
		return nil, errors.New("manager storage requires a MySQL DSN with an explicit user and database")
	}
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 10*time.Second, 10*time.Second, 10*time.Second
	cfg.ParseTime, cfg.Loc, cfg.Logger = true, time.UTC, &mysql.NopLogger{}
	if cfg.Params == nil {
		cfg.Params = make(map[string]string)
	}
	// The database must release an idle transaction even if this Go process is
	// suspended and cannot run its own deadlines. This applies only to manager
	// connections; active SQL is not an idle session.
	for key := range cfg.Params {
		if strings.EqualFold(key, "wait_timeout") {
			delete(cfg.Params, key)
		}
	}
	cfg.Params["wait_timeout"] = "30"
	return cfg, nil
}
