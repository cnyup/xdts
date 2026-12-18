package store

import (
	"context"
	"errors"

	"gorm.io/gorm"
)

// ErrPendingFull indicates that the next transaction would exceed the pending byte limit.
var ErrPendingFull = errors.New("PENDING_OVERFLOW: increase pending_max_bytes and repeat full sync")

// Pending stores ordered, complete source transactions during a read view.
// A job owns a single producer. No row is removed until the apply barrier.
type Pending interface {
	AppendPending(context.Context, string, int64, []byte, int64) error
	ReadPending(context.Context, string, int64) ([]byte, error)
	ClearPending(context.Context, string) error
}

func (s *Scope) pending(job string) (Pending, string, error) {
	p, ok := s.storage.(Pending)
	if !ok {
		return nil, "", errors.New("pending event store unavailable")
	}
	key, err := s.key(job)
	return p, key, err
}

// AppendPending queues one transaction under the scoped job ID.
func (s *Scope) AppendPending(ctx context.Context, job string, seq int64, body []byte, limit int64) error {
	p, key, err := s.pending(job)
	if err != nil {
		return err
	}
	return p.AppendPending(ctx, key, seq, body, limit)
}

// ReadPending reads a transaction from this scope by sequence number.
func (s *Scope) ReadPending(ctx context.Context, job string, seq int64) ([]byte, error) {
	p, key, err := s.pending(job)
	if err != nil {
		return nil, err
	}
	return p.ReadPending(ctx, key, seq)
}

// ClearPending clears only the scoped job queue.
func (s *Scope) ClearPending(ctx context.Context, job string) error {
	p, key, err := s.pending(job)
	if err != nil {
		return err
	}
	return p.ClearPending(ctx, key)
}

// AppendPending checks sequence continuity and the byte limit before inserting a transaction.
func (s *Runtime) AppendPending(ctx context.Context, job string, seq int64, body []byte, limit int64) error {
	if len(body) == 0 || job == "" {
		return errors.New("invalid pending event")
	}
	return s.transaction(ctx, func(tx *gorm.DB) error {
		var last, used int64
		if err := tx.Raw("SELECT COALESCE(MAX(seq),0), COALESCE(MAX(total_bytes),0) FROM (SELECT seq,total_bytes FROM pending_events WHERE job=? ORDER BY seq DESC LIMIT 1) AS pending_tail", job).Row().Scan(&last, &used); err != nil {
			return err
		}
		if seq != last+1 {
			return errors.New("pending event sequence gap")
		}
		if int64(len(body)) > limit-used {
			return ErrPendingFull
		}
		return tx.Exec("INSERT INTO pending_events(job,seq,body,total_bytes) VALUES(?,?,?,?)", job, seq, body, used+int64(len(body))).Error
	})
}

// ReadPending returns a transaction without removing it from the queue.
func (s *Runtime) ReadPending(ctx context.Context, job string, seq int64) ([]byte, error) {
	var body []byte
	err := s.withORM(ctx, func(db *gorm.DB) error {
		return db.Raw("SELECT body FROM pending_events WHERE job=? AND seq=?", job, seq).Row().Scan(&body)
	})
	return body, err
}

// ClearPending removes all queued transactions for a single job.
func (s *Runtime) ClearPending(ctx context.Context, job string) error {
	return s.withORM(ctx, func(db *gorm.DB) error {
		return db.Exec("DELETE FROM pending_events WHERE job=?", job).Error
	})
}
