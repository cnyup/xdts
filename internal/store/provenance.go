package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"gorm.io/gorm"
)

// Origin is shared by all pipelines owned by the same node. Receipt keys
// remain private to the writing pipeline.
type Origin struct {
	Endpoint    string
	GTID        string
	Pipeline    string
	Node        string
	Transaction string
	Visited     []string
	Receipt     string
}

// Provenance records target commits for node-wide transaction loop detection.
type Provenance interface {
	ReserveOrigin(ctx context.Context, origin Origin) error
	CompleteOrigin(ctx context.Context, origin Origin, receipt Item, intentKey string) error
	LookupOrigin(ctx context.Context, endpoint, gtid string) (*Origin, error)
}

// ErrOriginPending indicates a commit whose outcome still requires reconciliation.
var ErrOriginPending = errors.New("LOOP_COMMIT_UNKNOWN: pending target commit requires reconciliation")

// ErrOriginUnavailable indicates missing or unreadable transaction provenance.
var ErrOriginUnavailable = errors.New("LOOP_CONTROL_UNAVAILABLE: node provenance store unavailable")

// ReserveOrigin reserves an endpoint in the shared node store.
func (s *Scope) ReserveOrigin(ctx context.Context, origin Origin) error {
	p, ok := s.storage.(Provenance)
	if !ok {
		return ErrOriginUnavailable
	}
	return p.ReserveOrigin(ctx, origin)
}

// CompleteOrigin scopes receipt and intent keys while keeping the origin visible to other pipelines.
func (s *Scope) CompleteOrigin(ctx context.Context, o Origin, receipt Item, intent string) error {
	p, ok := s.storage.(Provenance)
	if !ok {
		return ErrOriginUnavailable
	}
	var err error
	if receipt.Key, err = s.key(receipt.Key); err != nil {
		return err
	}
	if intent, err = s.key(intent); err != nil {
		return err
	}
	return p.CompleteOrigin(ctx, o, receipt, intent)
}

// LookupOrigin searches all pipelines on this node for the target transaction.
func (s *Scope) LookupOrigin(ctx context.Context, endpoint, gtid string) (*Origin, error) {
	p, ok := s.storage.(Provenance)
	if !ok {
		return nil, ErrOriginUnavailable
	}
	return p.LookupOrigin(ctx, endpoint, gtid)
}

// ReserveOrigin runs after DML and before COMMIT. A crash leaves a durable
// fence. Neither a reader nor another attempt may guess the commit result.
func (s *Runtime) ReserveOrigin(ctx context.Context, o Origin) error {
	if o.Endpoint == "" || o.Receipt == "" || o.Pipeline == "" {
		return ErrOriginUnavailable
	}
	return s.withORM(ctx, func(db *gorm.DB) error {
		statement := "INSERT OR IGNORE INTO pending_origin(endpoint,edge_id,receipt,created_at) VALUES(?,?,?,?)"
		if s.shared != nil {
			statement = "INSERT INTO pending_origin(endpoint,edge_id,receipt,created_at) VALUES(?,?,?,?)"
			var found bool
			if err := db.Raw("SELECT EXISTS(SELECT 1 FROM pending_origin WHERE endpoint=? AND edge_id=? AND receipt=?)", o.Endpoint, o.Pipeline, o.Receipt).Row().Scan(&found); err != nil {
				return err
			}
			if found {
				return ErrOriginPending
			}
		}
		result := db.Exec(statement, o.Endpoint, o.Pipeline, o.Receipt, time.Now().UnixMilli())
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return ErrOriginPending
		}
		return nil
	})
}

// CompleteOrigin publishes the GTID and the receipt together, removing the
// fence only if both writes have succeeded.
func (s *Runtime) CompleteOrigin(ctx context.Context, o Origin, receipt Item, intent string) error {
	if o.GTID == "" || len(o.Visited) == 0 || o.Transaction == "" || receipt.Delete {
		return ErrOriginUnavailable
	}
	encoded, err := json.Marshal(receipt.Value)
	if err != nil {
		return err
	}
	visited, err := json.Marshal(o.Visited)
	if err != nil {
		return err
	}
	return s.transaction(ctx, func(tx *gorm.DB) error {
		d := tx.Exec("DELETE FROM pending_origin WHERE endpoint=? AND edge_id=? AND receipt=?", o.Endpoint, o.Pipeline, o.Receipt)
		if d.Error != nil {
			return d.Error
		}
		if d.RowsAffected != 1 {
			return ErrOriginPending
		}
		if err := tx.Exec("INSERT INTO sync_tx_gtid(endpoint,target_gtid,edge_id,source_node_id,transaction_id,visited,created_at) VALUES(?,?,?,?,?,?,?)", o.Endpoint, o.GTID, o.Pipeline, o.Node, o.Transaction, visited, time.Now().UnixMilli()).Error; err != nil {
			return err
		}
		if err := writeSnapshot(tx, receipt.Key, s.key.Seal("runtime/data/"+receipt.Key, encoded)); err != nil {
			return err
		}
		return deleteSnapshot(tx, intent)
	})
}

// LookupOrigin returns the transaction origin, or nil if unknown. Pending commits block lookup.
func (s *Runtime) LookupOrigin(ctx context.Context, endpoint, gtid string) (*Origin, error) {
	var item *Origin
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		var pending bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM pending_origin WHERE endpoint=?)", endpoint).Row().Scan(&pending); err != nil {
			return err
		}
		if pending {
			return ErrOriginPending
		}
		var path []byte
		o := Origin{Endpoint: endpoint, GTID: gtid}
		if err := tx.Raw("SELECT edge_id,source_node_id,transaction_id,visited FROM sync_tx_gtid WHERE endpoint=? AND target_gtid=?", endpoint, gtid).Row().Scan(&o.Pipeline, &o.Node, &o.Transaction, &path); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		}
		if err := json.Unmarshal(path, &o.Visited); err != nil || len(o.Visited) == 0 {
			return ErrOriginUnavailable
		}
		item = &o
		return nil
	})
	return item, err
}

func migrateRuntime(db *gorm.DB) error {
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("CREATE TABLE IF NOT EXISTS runtime_migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)").Error; err != nil {
			return err
		}
		var version int
		if err := tx.Raw("SELECT COALESCE(MAX(version),0) FROM runtime_migrations").Row().Scan(&version); err != nil {
			return err
		}
		migrations := [][]string{{
			"CREATE TABLE sync_tx_gtid (endpoint TEXT NOT NULL, target_gtid TEXT NOT NULL, edge_id TEXT NOT NULL, source_node_id TEXT NOT NULL, transaction_id TEXT NOT NULL, visited BLOB NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY(endpoint,target_gtid))",
			"CREATE TABLE pending_origin (endpoint TEXT NOT NULL, edge_id TEXT NOT NULL, receipt TEXT NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY(endpoint,edge_id,receipt))",
			"CREATE INDEX sync_tx_gtid_time ON sync_tx_gtid(created_at)",
		}, {
			"CREATE TABLE pending_events (job TEXT NOT NULL, seq INTEGER NOT NULL, body BLOB NOT NULL, total_bytes INTEGER NOT NULL, PRIMARY KEY(job,seq))",
		}}
		if version > len(migrations) {
			return errors.New("unsupported runtime schema")
		}
		for ; version < len(migrations); version++ {
			for _, statement := range migrations[version] {
				if err := tx.Exec(statement).Error; err != nil {
					return err
				}
			}
			if err := tx.Exec("INSERT INTO runtime_migrations(version,applied_at) VALUES(?,?)", version+1, time.Now().UnixMilli()).Error; err != nil {
				return err
			}
		}
		return nil
	})
}
