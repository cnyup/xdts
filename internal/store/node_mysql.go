package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
	"xdts.io/mysql/internal/credential"
)

var errNodeOwnershipLost = errors.New("shared node storage ownership lost")

// Leave room for MySQL framing and encryption around a 64 MiB message.
const nodeStorageMinPacket = 65 << 20

type nodeStorageOwner struct {
	ID      uint64 `gorm:"primaryKey;autoIncrement:false"`
	NodeID  string `gorm:"size:80;not null"`
	Session string `gorm:"size:32;not null"`
	KeyTest []byte `gorm:"type:varbinary(128);not null"`
}

func (nodeStorageOwner) TableName() string { return "xdts_node_storage_owner" }

// NodeMySQL owns a logical Node's shared runtime and transport state. A standby
// waits on the server's named lock. Changing Session under the row lock fences
// every old writer before the new process may read or mutate durable state.
type NodeMySQL struct {
	shared       *SharedMySQL
	conn         *sql.Conn
	connMu       sync.Mutex
	ownedORM     *gorm.DB
	connectionID uint64
	name         string
	session      string
	ctx          context.Context
	cancel       context.CancelCauseFunc
	watch        chan struct{}
	key          *credential.Box
}

// OpenNodeMySQL waits until the previous instance releases the Node's storage.
// Each logical Node uses a dedicated schema and the same encryption key on all
// replicas. Keep the pinned connection separate from the transaction pool.
func OpenNodeMySQL(ctx context.Context, dsn, nodeID string, key *credential.Box) (*NodeMySQL, error) {
	if nodeID == "" || key == nil {
		return nil, errors.New("shared node storage requires a node identity and encryption key")
	}
	cfg, err := sharedMySQLConfig(dsn)
	if err != nil {
		return nil, errors.New("shared node storage requires a MySQL DSN with an explicit user and database")
	}
	cfg.MaxAllowedPacket = 0 // Load the server's packet limit for each connection.
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, errors.New("initialize shared node storage connector failed")
	}
	shared, err := openSharedMySQL(connector, databaseProbeInterval, databaseProbeTimeout, databaseFailureLimit)
	if err != nil {
		return nil, errors.New("open shared node storage failed")
	}
	conn, err := shared.db.Conn(ctx)
	if err != nil {
		_ = shared.Close()
		return nil, errors.New("reserve shared node storage ownership connection failed")
	}
	leaseCtx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	s := &NodeMySQL{shared: shared, conn: conn, key: key, ctx: leaseCtx, cancel: cancel}
	if err := s.acquire(ctx, nodeID); err != nil {
		_ = s.Close()
		return nil, err
	}
	s.watch = make(chan struct{})
	go s.monitor()
	return s, nil
}

func (s *NodeMySQL) acquire(ctx context.Context, nodeID string) error {
	var database string
	var caseInsensitive, flushMode int
	var packetSize int64
	err := s.conn.QueryRowContext(ctx, "SELECT DATABASE(), @@lower_case_table_names, @@innodb_flush_log_at_trx_commit, @@max_allowed_packet, CONNECTION_ID()").
		Scan(&database, &caseInsensitive, &flushMode, &packetSize, &s.connectionID)
	if err != nil || database == "" || flushMode != 1 {
		return errors.New("shared node storage requires a dedicated InnoDB database with innodb_flush_log_at_trx_commit=1")
	}
	if packetSize < nodeStorageMinPacket {
		return errors.New("shared node storage requires max_allowed_packet of at least 65 MiB")
	}
	s.name = strings.Replace(mysqlSchemaLockName(database, caseInsensitive != 0), "xdts.schema.", "xdts.node.", 1)
	for {
		var locked sql.NullInt64
		err := s.conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,1)", s.name).Scan(&locked)
		if err != nil || !locked.Valid {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return errors.New("acquire shared node storage ownership failed")
		}
		if locked.Int64 == 1 {
			break
		}
	}
	// SQL on this connection cannot resume after the named lock has passed to
	// another replica. In particular, a delayed bootstrap cannot overwrite a
	// newer owner's epoch using a different connection from the pool.
	s.ownedORM, err = gorm.Open(gormmysql.New(gormmysql.Config{Conn: s.conn, SkipInitializeWithVersion: true}), &gorm.Config{
		SkipDefaultTransaction: true, DisableAutomaticPing: true, Logger: logger.Discard,
	})
	if err != nil {
		return errors.New("initialize shared node storage ownership ORM failed")
	}
	if err := s.Initialize(ctx, func(db *gorm.DB) error {
		if !db.Migrator().HasTable(&nodeStorageOwner{}) {
			var tables int64
			if err := db.Raw("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()").Scan(&tables).Error; err != nil {
				return err
			}
			if tables != 0 {
				return errors.New("shared node storage must be provisioned in its own empty database")
			}
		}
		return db.Set("gorm:table_options", "ENGINE=InnoDB").AutoMigrate(&nodeStorageOwner{})
	}); err != nil {
		return err
	}
	var session [16]byte
	if _, err := rand.Read(session[:]); err != nil {
		return err
	}
	s.session = hex.EncodeToString(session[:])
	return s.ownedORM.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var owner nodeStorageOwner
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&owner, 1).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return tx.Create(&nodeStorageOwner{ID: 1, NodeID: nodeID, Session: s.session,
				KeyTest: s.key.Seal("shared-node/"+nodeID, []byte(nodeID))}).Error
		}
		if err != nil {
			return err
		}
		if owner.NodeID != nodeID {
			return errors.New("shared storage belongs to another node")
		}
		if probe, err := s.key.Open("shared-node/"+nodeID, owner.KeyTest); err != nil || string(probe) != nodeID {
			return errors.New("shared node storage encryption key does not match")
		}
		return tx.Model(&owner).Update("session", s.session).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

// Context ends when the active instance loses the database session.
func (s *NodeMySQL) Context() context.Context { return s.ctx }

func (s *NodeMySQL) monitor() {
	defer close(s.watch)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if !s.connMu.TryLock() {
				continue
			}
			ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
			var owned bool
			// Keeping this session active also keeps MySQL's idle timeout
			// from releasing an otherwise healthy primary's lock.
			err := s.conn.QueryRowContext(ctx, "SELECT COALESCE(IS_USED_LOCK(?)=CONNECTION_ID(), FALSE)", s.name).Scan(&owned)
			cancel()
			s.connMu.Unlock()
			if err != nil || !owned {
				s.cancel(errNodeOwnershipLost)
				return
			}
		}
	}
}

// Transaction checks ownership in the same transaction as each persisted
// operation. The row lock also prevents a promotion during an in-flight write.
func (s *NodeMySQL) Transaction(ctx context.Context, operation func(*gorm.DB) error) error {
	if s.ctx.Err() != nil {
		return context.Cause(s.ctx)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	return s.shared.Transaction(ctx, func(tx *gorm.DB) error {
		// Check under the row lock so a successor cannot rotate the owner
		// between this check and commit.
		var session string
		var owned bool
		if err := tx.Raw("SELECT session, COALESCE(IS_USED_LOCK(?)=?, FALSE) FROM xdts_node_storage_owner WHERE id=1 FOR UPDATE", s.name, s.connectionID).
			Row().Scan(&session, &owned); err != nil {
			return err
		}
		if session != s.session || !owned {
			s.cancel(errNodeOwnershipLost)
			return errNodeOwnershipLost
		}
		return operation(tx)
	})
}

// WithORM fences reads and writes, including operations that do not require a
// transaction on the private SQLite backend.
func (s *NodeMySQL) WithORM(ctx context.Context, operation func(*gorm.DB) error) error {
	return s.Transaction(ctx, operation)
}

// Initialize applies schema preparation while the ownership session is held.
func (s *NodeMySQL) Initialize(ctx context.Context, operation func(*gorm.DB) error) error {
	// A probe queued behind a migration can time out and close the pinned
	// driver connection. A running migration itself keeps the session busy.
	s.connMu.Lock()
	defer s.connMu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	if s.ctx.Err() != nil {
		return context.Cause(s.ctx)
	}
	// Give each migration statement its own chain while retaining the
	// InnoDB table option and the lock-owning connection.
	db := s.ownedORM.WithContext(ctx).Set("gorm:table_options", "ENGINE=InnoDB").Session(&gorm.Session{})
	return operation(db)
}

// Runtime opens the snapshot, pending transaction and provenance tables on
// the shared ownership session.
func (s *NodeMySQL) Runtime(ctx context.Context) (*Runtime, error) {
	const options = " ENGINE=InnoDB"
	tables := []string{
		"CREATE TABLE IF NOT EXISTS runtime (id VARBINARY(512) PRIMARY KEY, version INT NOT NULL, payload LONGBLOB, size BIGINT NOT NULL DEFAULT 0, chunks INT NOT NULL DEFAULT 0, hash VARBINARY(32))" + options,
		"CREATE TABLE IF NOT EXISTS runtime_chunks (id VARBINARY(512) PRIMARY KEY, payload LONGBLOB NOT NULL)" + options,
		"CREATE TABLE IF NOT EXISTS pending_events (job VARBINARY(512) NOT NULL, seq BIGINT NOT NULL, body LONGBLOB NOT NULL, total_bytes BIGINT NOT NULL, PRIMARY KEY(job,seq))" + options,
		"CREATE TABLE IF NOT EXISTS sync_tx_gtid (endpoint VARBINARY(128) NOT NULL, target_gtid VARBINARY(128) NOT NULL, edge_id VARBINARY(128) NOT NULL, source_node_id VARBINARY(128) NOT NULL, transaction_id VARBINARY(128) NOT NULL, visited BLOB NOT NULL, created_at BIGINT NOT NULL, PRIMARY KEY(endpoint,target_gtid))" + options,
		"CREATE TABLE IF NOT EXISTS pending_origin (endpoint VARBINARY(128) NOT NULL, edge_id VARBINARY(128) NOT NULL, receipt VARBINARY(128) NOT NULL, created_at BIGINT NOT NULL, PRIMARY KEY(endpoint,edge_id,receipt))" + options,
	}
	err := s.Initialize(ctx, func(db *gorm.DB) error {
		for _, statement := range tables {
			if err := db.Exec(statement).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &Runtime{shared: s, key: s.key}, nil
}

// Close releases the pinned connection after all Node workers have stopped.
func (s *NodeMySQL) Close() error {
	s.cancel(context.Canceled)
	if s.watch != nil {
		<-s.watch
	}
	// Discard the physical connection, including any lock with a lost reply.
	_ = s.conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = s.conn.Close()
	return s.shared.Close()
}
