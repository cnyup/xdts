package p2p

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
)

var errForbidden = ErrUnauthorized
var errInvalid = errors.New("invalid P2P request")

type database interface {
	WithORM(context.Context, func(*gorm.DB) error) error
	Transaction(context.Context, func(*gorm.DB) error) error
}

// Coordinator serializes durable discovery, fencing and control records. A
// Manager uses shared MySQL; each Node uses its exclusively opened P2P SQLite.
type Coordinator struct {
	db    database
	close func() error
}

func (c *Coordinator) migrate(tx *gorm.DB) error {
	if err := tx.AutoMigrate(&coordinateLockRow{}, &directoryVersionRow{}, &peerRow{}, &bindingRow{}, &leaseRow{}, &journalRow{}, &controlReceiptRow{}, &checkpointRow{}, &cursorRow{}, &inboxRow{}, &inboxReceiptRow{}); err != nil {
		return err
	}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&directoryVersionRow{ID: 1}).Error; err != nil {
		return err
	}
	return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&coordinateLockRow{ID: 1}).Error
}

// Close releases this coordinator's database pool.
func (c *Coordinator) Close() error {
	if c.close != nil {
		return c.close()
	}
	return nil
}

// transaction serializes changes within one authority. The lock is acquired
// before reading database time or any expiring ownership.
func (c *Coordinator) transaction(ctx context.Context, operation func(*gorm.DB, int64) error) error {
	return c.db.Transaction(ctx, func(tx *gorm.DB) error {
		if tx.Dialector.Name() == "sqlite" {
			// SQLite needs a write to reserve the transaction; MySQL can hold
			// the same exclusive authority lock without producing redo/binlog.
			if err := tx.Model(&coordinateLockRow{}).Where("id = ?", 1).UpdateColumn("version", gorm.Expr("version + 1")).Error; err != nil {
				return err
			}
		} else {
			var lock coordinateLockRow
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&lock, "id = ?", 1).Error; err != nil {
				return err
			}
		}
		now, err := databaseNow(tx)
		if err != nil {
			return err
		}
		return operation(tx, now)
	})
}

func (c *Coordinator) execute(ctx context.Context, p Principal, r coordinateRequest) (coordinateResponse, error) {
	var out coordinateResponse
	if p.ID == "" || len(r.Session) != 64 {
		return out, errForbidden
	}
	err := c.transaction(ctx, func(tx *gorm.DB, now int64) error {
		if r.Action == "register" {
			if r.RelayOnly {
				if !p.Relay || len(p.Pipelines) != 0 || p.Manager {
					return errForbidden
				}
				p.RelayOnly = true
			}
			p.RelayActive, p.RelayCapacity = r.RelayActive, r.RelayCapacity
			if err := c.register(tx, now, p, r); err != nil {
				return err
			}
			return c.network(tx, now, p, &out)
		}
		return c.executeRequest(tx, now, p, r, &out)
	})
	return out, err
}

func (c *Coordinator) executeRequest(tx *gorm.DB, now int64, p Principal, r coordinateRequest, out *coordinateResponse) error {
	var peer peerRow
	if err := tx.First(&peer, "id = ?", p.ID).Error; err != nil || peer.Session != r.Session || peer.Expires <= now {
		return transport.ErrLeaseLost
	}
	switch r.Action {
	case "discover":
		profile, err := json.Marshal(p)
		if err != nil {
			return err
		}
		if err := tx.Model(&peer).Updates(map[string]any{"profile": profile, "expires": now + leaseTTL.Milliseconds()}).Error; err != nil {
			return err
		}
		return c.network(tx, now, p, out)
	case "heartbeat":
		if !p.Manager {
			query := tx.Where("peer = ?", p.ID)
			if len(p.Pipelines) > 0 {
				query = query.Where("pipeline NOT IN ?", p.Pipelines)
			}
			if err := query.Delete(&cursorRow{}).Error; err != nil {
				return err
			}
		}
		return tx.Model(&peer).Update("expires", now+leaseTTL.Milliseconds()).Error
	case "unregister":
		if err := tx.Where("peer = ? AND session = ?", p.ID, r.Session).Delete(&bindingRow{}).Error; err != nil {
			return err
		}
		if err := tx.Model(&leaseRow{}).Where("peer = ? AND session = ?", p.ID, r.Session).Update("expires", int64(0)).Error; err != nil {
			return err
		}
		return tx.Model(&peer).Update("expires", int64(0)).Error
	case "subscribe", "unsubscribe", "queue-claim":
		return c.binding(tx, now, p, peer, r, out)
	case "resolve":
		return c.resolve(tx, now, p, peer, r, out)
	case "validate":
		return c.validateDelivery(tx, now, p, peer, r)
	case "acquire", "renew", "release":
		return c.sourceLease(tx, now, p, peer, r, out)
	case "recover", "compact", "pending":
		return c.checkpoint(tx, now, p, peer, r, out)
	case "controls":
		return c.controls(tx, now, p, r, out)
	case "inspect", "restore":
		return c.topology(tx, now, p, r, out)
	default:
		return errInvalid
	}
}

func (c *Coordinator) register(tx *gorm.DB, now int64, p Principal, r coordinateRequest) error {
	if !p.Manager && (p.Endpoint == "" || r.Endpoint != p.Endpoint) {
		return errForbidden
	}
	if !validEndpoint(r.Endpoint) || len(r.Secret) != 64 {
		return errInvalid
	}
	var previous peerRow
	err := tx.First(&previous, "id = ?", p.ID).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	if err == nil && previous.Expires > now && (previous.Session != r.Session || previous.Endpoint != r.Endpoint || previous.Secret != r.Secret) {
		return transport.ErrLeaseHeld
	}
	if previous.Session != r.Session {
		if err := tx.Where("peer = ?", p.ID).Delete(&bindingRow{}).Error; err != nil {
			return err
		}
	}
	if previous.Session != r.Session || previous.Expires <= now {
		if err := tx.Model(&leaseRow{}).Where("peer = ?", p.ID).Update("expires", int64(0)).Error; err != nil {
			return err
		}
		if err := tx.Where("peer = ?", p.ID).Delete(&cursorRow{}).Error; err != nil {
			return err
		}
	}
	if p.Manager && previous.Session != r.Session {
		// A Manager that starts is the moment the runs before it become history.
		if err := c.retireManagers(tx, now); err != nil {
			return err
		}
	}
	profilePrincipal := p
	profilePrincipal.Directory = nil
	profile, err := json.Marshal(profilePrincipal)
	if err != nil {
		return err
	}
	if previous.Endpoint != r.Endpoint || previous.Certificate != r.Certificate || !bytes.Equal(previous.Profile, profile) {
		if err := tx.Model(&directoryVersionRow{}).Where("id = ?", 1).UpdateColumn("version", gorm.Expr("version + 1")).Error; err != nil {
			return err
		}
	}
	return tx.Save(&peerRow{ID: p.ID, Session: r.Session, Endpoint: r.Endpoint, Secret: r.Secret, Expires: now + leaseTTL.Milliseconds(), Certificate: r.Certificate, Profile: profile}).Error
}

// retireManagers forgets the Managers whose lease lapsed more than managerRetention ago, with
// their bindings. Every registration reads all remaining rows. Only a row whose
// profile says that it is a Manager is taken: a Node keeps its row however long it has been
// away, and may be named like a Manager.
func (c *Coordinator) retireManagers(tx *gorm.DB, now int64) error {
	var rows []peerRow
	if err := tx.Select("id", "profile").Where("expires < ?", now-managerRetention.Milliseconds()).Find(&rows).Error; err != nil {
		return err
	}
	var retired []string
	for _, row := range rows {
		var principal Principal
		if json.Unmarshal(row.Profile, &principal) == nil && principal.Manager {
			retired = append(retired, row.ID)
		}
	}
	for ids := range slices.Chunk(retired, 256) {
		if err := tx.Where("peer IN ?", ids).Delete(&bindingRow{}).Error; err != nil {
			return err
		}
		if err := tx.Where("id IN ?", ids).Delete(&peerRow{}).Error; err != nil {
			return err
		}
	}
	return nil
}

func (p Principal) allowsQueue(name string) bool {
	if p.Manager {
		return name == "manager"
	}
	if name == "node."+p.ID {
		return true
	}
	id, ok := strings.CutPrefix(name, "pipeline.")
	return ok && slices.Contains(p.LoadPipelines, id)
}

func (p Principal) allowsRoute(route string) bool {
	if p.Manager {
		return strings.HasPrefix(route, "node.") && len(strings.Split(route, ".")) == 3
	}
	words := strings.Split(route, ".")
	if len(words) == 3 && words[0] == "node" {
		return slices.Contains(p.PeerRoutes, route)
	}
	if len(words) == 3 && words[0] == "manager" {
		return words[2] == p.ID
	}
	if len(words) != 2 {
		return false
	}
	if words[0] == "data" {
		return slices.Contains(p.SelectPipelines, words[1]) || slices.Contains(p.LoadPipelines, words[1])
	}
	return words[0] == "control" && slices.Contains(p.Pipelines, words[1])
}

func (c *Coordinator) checkedLease(tx *gorm.DB, now int64, peer peerRow, token leaseToken) (leaseRow, error) {
	var row leaseRow
	if token.Name == "" || token.ID == "" || tx.First(&row, "name = ?", token.Name).Error != nil || row.ID != token.ID || row.Generation != token.Generation || row.Peer != peer.ID || row.Session != peer.Session || row.Expires <= now {
		return row, transport.ErrLeaseLost
	}
	return row, nil
}

func (row leaseRow) token() leaseToken {
	return leaseToken{Name: row.Name, ID: row.ID, Generation: row.Generation}
}

// NewCoordinator prepares shared P2P tables in the management MySQL database.
func NewCoordinator(dsn string) (*Coordinator, error) {
	db, err := store.OpenSharedMySQL(dsn)
	if err != nil {
		return nil, err
	}
	c := &Coordinator{db: db, close: db.Close}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := db.WithSchemaLock(ctx, c.migrate); err != nil {
		_ = db.Close()
		return nil, errors.New("prepare P2P coordination storage failed")
	}
	return c, nil
}

func databaseNow(tx *gorm.DB) (int64, error) {
	query := "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS SIGNED)"
	if tx.Dialector.Name() == "sqlite" {
		query = "SELECT CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"
	}
	var now int64
	err := tx.Raw(query).Scan(&now).Error
	return now, err
}
