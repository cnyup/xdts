package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"maps"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// movedRowInsert rebuilds a missing row at its new primary key when extraction may have
// skipped the original insert. Require a full after-image to avoid filling omitted columns
// with defaults. Replays also require proof that the original transaction did not take effect.
func movedRowInsert(ctx context.Context, tx *sql.Tx, event *datav1alpha1.RowEvent, skipNoRow bool, policy, syncMode string) (query string, args []any, ok bool, err error) {
	if !canInsertMovedRow(event, skipNoRow) {
		return "", nil, false, nil
	}
	policy, err = movedRowPolicy(ctx, tx, event, policy)
	if err != nil {
		return "", nil, false, err
	}
	moved := iproto.CloneMessage(event)
	moved.Kind, moved.Before, moved.UpdatedColumns = "insert", nil, nil
	query, args, err = buildRowDML(moved, policy, syncMode)
	if err != nil || query == "" {
		return "", nil, false, err
	}
	return query, args, true, nil
}

func canInsertMovedRow(event *datav1alpha1.RowEvent, skipNoRow bool) bool {
	return (skipNoRow || event.Remedy) && primaryKeyChanged(event) && holdsEveryColumn(event)
}

// holdsEveryColumn reports whether the after image of an event has a value for each column that the
// event lists for its table.
func holdsEveryColumn(event *datav1alpha1.RowEvent) bool {
	if len(event.Columns) == 0 {
		return false
	}
	for _, column := range event.Columns {
		if _, exists := event.After[column]; !exists {
			return false
		}
	}
	return true
}

// movedRowIntent covers the whole target transaction, including rows later
// deleted, moved again or overwritten. Only digests and event indexes leave
// the target. The before image prevents replay over independent target edits.
type movedRowIntent struct {
	Before   string `json:"before"`
	After    string `json:"after"`
	Inserted []int  `json:"inserted,omitempty"`
}

// movedRowState locks every addressed key, including old and new composite
// keys. Hash what MySQL actually stored so conversions, NULLs and collation
// rules are the same on both attempts. Bind the state to the ordered events
// in case an older transaction is re-extracted with a different mapping.
func movedRowState(ctx context.Context, tx *sql.Tx, events []*datav1alpha1.RowEvent) (string, error) {
	h := sha256.New()
	for len(events) > 0 {
		first := events[0]
		table, err := qualifiedTableName(first.Schema, first.Table)
		if err != nil {
			return "", err
		}
		columns := first.Keys
		if len(columns) == 0 {
			columns = first.Columns
		}
		predicate := func(event *datav1alpha1.RowEvent, values map[string]*valuev1alpha1.SQLValue) (string, []any, error) {
			if len(first.Keys) == 0 {
				return matchAll(columns, values, event.ColumnKinds)
			}
			return buildPrimaryKeyPredicate(first.Keys, values, event.ColumnKinds)
		}
		order := make([]string, len(columns))
		for i, name := range columns {
			if order[i], err = sqlvalue.QuoteColumn(name); err != nil {
				return "", err
			}
		}
		if len(order) == 0 || len(order) > maxStatementPlaceholders/2 {
			return "", errors.New("cannot verify moved rows without an addressable key")
		}
		var terms []string
		var args []any
		for len(events) > 0 && len(terms) < 128 && len(args)+2*len(order) <= maxStatementPlaceholders {
			event := events[0]
			if event.Schema != first.Schema || event.Table != first.Table || !slices.Equal(event.Keys, first.Keys) || len(first.Keys) == 0 && !slices.Equal(event.Columns, columns) {
				break
			}
			events = events[1:]
			encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(event)
			if err != nil {
				return "", errors.New("cannot fingerprint moved row event")
			}
			digestField(h, encoded)
			if event.Kind != "insert" && len(event.Before) > 0 {
				predicate, values, err := predicate(event, event.Before)
				if err != nil {
					return "", err
				}
				terms = append(terms, "("+predicate+")")
				args = append(args, values...)
			}
			if event.Kind == "delete" || (event.Kind == "update" && len(event.Before) > 0 && len(event.Keys) > 0 && !primaryKeyChanged(event)) {
				continue
			}
			after := event.After
			if event.Kind == "update" && len(event.Before) > 0 {
				after = maps.Clone(event.Before)
				maps.Copy(after, event.After)
			}
			predicate, values, err := predicate(event, after)
			if err != nil {
				return "", err
			}
			terms = append(terms, "("+predicate+")")
			args = append(args, values...)
		}
		query := "SELECT * FROM " + table + " WHERE " + strings.Join(terms, " OR ") + " ORDER BY " + strings.Join(order, ",") + " FOR UPDATE"
		rows, err := tx.QueryContext(ctx, query, args...)
		if err == nil {
			err = digestMovedRows(h, rows)
		}
		if err != nil {
			return "", newDatabaseOperationError("target moved row verification failed", err)
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func digestField(h hash.Hash, b []byte) {
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(b))))
	h.Write(b)
}

func digestMovedRows(h hash.Hash, rows *sql.Rows) error {
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	values := make([]sql.RawBytes, len(columns))
	dest := make([]any, len(columns))
	for i, name := range columns {
		digestField(h, []byte(name))
		dest[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		h.Write([]byte{1})
		for _, value := range values {
			if value == nil {
				h.Write([]byte{0})
			} else {
				h.Write([]byte{1})
				digestField(h, value)
			}
		}
	}
	h.Write([]byte{0})
	return rows.Err()
}

// movedRowPolicy allows upsert only when the new primary key exists. Otherwise a secondary
// unique-key collision could overwrite an unrelated row, even on replay.
func movedRowPolicy(ctx context.Context, tx *sql.Tx, event *datav1alpha1.RowEvent, policy string) (string, error) {
	switch strings.ToLower(policy) {
	case "update", "upsert", "ignore":
	default:
		return policy, nil
	}
	table, err := qualifiedTableName(event.Schema, event.Table)
	if err != nil {
		return "", err
	}
	where, args, err := buildPrimaryKeyPredicate(event.Keys, event.After, event.ColumnKinds)
	if err != nil {
		return "", err
	}
	var exists int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+table+" WHERE "+where+" FOR UPDATE", args...).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return "strict", nil
	}
	if err != nil {
		return "", newDatabaseOperationError("target moved row conflict check failed", err)
	}
	return policy, nil
}
