package database

import (
	"database/sql"
	"errors"
	"time"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// ErrorFactory constructs sanitized diagnostics without consulting mutable worker state.
type ErrorFactory func(operation string, cause error) error

// Pool owns the SQL connections of one worker. Open and Close run only in that
// worker's execution context; separate workers create separate pools.
type Pool struct {
	connections map[string]*sql.DB
	error       ErrorFactory
}

// Open validates current source options before reusing or preparing its SQL handle.
// A prepared handle does not imply that the remote server is reachable or ready.
func (p *Pool) Open(source *corev1alpha1.DataSource) (*sql.DB, error) {
	cfg, err := NewConfig(source)
	if err != nil {
		return nil, err
	}
	if db := p.connections[source.Id]; db != nil {
		return db, nil
	}
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, p.error("database initialization failed", err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)
	p.connections[source.Id] = db
	return db, nil
}

// Close closes every owned handle and joins errors without changing cache identity.
func (p *Pool) Close() error {
	var result error
	for _, db := range p.connections {
		result = errors.Join(result, db.Close())
	}
	return result
}

// New creates a connection owner with explicitly supplied diagnostic semantics.
// No connections are opened until a caller invokes Open.
func New(factory ErrorFactory) (*Pool, error) {
	if factory == nil {
		return nil, errors.New("database error factory is required")
	}
	return &Pool{connections: make(map[string]*sql.DB), error: factory}, nil
}
