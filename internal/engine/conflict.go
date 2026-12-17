package engine

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"google.golang.org/protobuf/proto"
	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/engine/sqlvalue"
	core "xdts.io/mysql/proto/core/v1alpha1"
	data "xdts.io/mysql/proto/data/v1alpha1"
)

type conflictReader func(string, []any, int) ([]any, error)
type conflictWriter func(string, []any) error

// Resolve only MySQL 1062. A truncation or foreign key error must never be
// hidden by the conflict policy. The caller owns one open target transaction.
func (e *Engine) resolveDuplicate(ctx context.Context, r *data.RowEvent, cause error, read conflictReader, write conflictWriter) (bool, error) {
	if Classify(cause) != CodeConflict {
		return false, cause
	}
	policy := strings.ToLower(e.config.Pipeline.Parameters.ConflictPolicy)
	if policy == "ignore" {
		return true, nil
	}
	if policy != "overwrite" && policy != "lua" {
		return false, cause
	}
	if !holdsEveryColumn(r) || primaryKeyChanged(r) {
		return false, errors.New("CONFLICT_UNRESOLVED: overwrite needs a complete image and stable primary key")
	}
	if policy == "lua" {
		script := e.luaProcessors[r.PairId]
		if script == nil {
			return false, errors.New("CONFLICT_UNRESOLVED: missing script")
		}
		columns := make([]string, len(r.Columns))
		for i, name := range r.Columns {
			quoted, err := sqlvalue.QuoteColumn(name)
			if err != nil {
				return false, err
			}
			columns[i] = quoted
		}
		query, args, err := rowLookup(r, strings.Join(columns, ","))
		if err != nil {
			return false, err
		}
		values, err := read(query, args, len(columns))
		if err != nil {
			return false, newDatabaseOperationError("read conflicting row failed", err)
		}
		if len(values) != len(columns) {
			return false, errors.New("CONFLICT_UNRESOLVED: competing unique key has a different primary key")
		}
		dst := r.DeepCopy()
		dst.After, err = sqlvalue.NewTable(r.ColumnKinds).DecodeSQLRow(r.Columns, values)
		if err != nil {
			return false, err
		}
		dst.Before = nil
		action, merged, err := script.Resolve(ctx, r, dst)
		if err != nil {
			return false, err
		}
		switch action {
		case "ignore":
			return true, nil
		case "error":
			return false, cause
		case "custom":
			if !holdsEveryColumn(merged) {
				return false, errors.New("CONFLICT_UNRESOLVED: incomplete merge")
			}
			for _, key := range r.Keys {
				if !proto.Equal(r.After[key], merged.After[key]) {
					return false, errors.New("CONFLICT_UNRESOLVED: cannot change key")
				}
			}
			r = merged
		}
	}
	table, err := qualifiedTableName(r.Schema, r.Table)
	if err != nil {
		return false, err
	}
	where, keys, err := buildPrimaryKeyPredicate(r.Keys, r.After, r.ColumnKinds)
	if err != nil {
		return false, err
	}
	insert := r.DeepCopy()
	insert.Kind = "insert"
	q, args, err := buildRowDML(insert, "error", "ROW")
	if err != nil {
		return false, err
	}
	slog.Warn("overwriting conflicting row", slog.String("pipeline_id", e.config.Pipeline.Id), slog.String("table", r.Table), slog.String("error_code", string(CodeConflict)))
	if err = write("DELETE FROM "+table+" WHERE "+where, keys); err != nil {
		return false, err
	}
	return false, write(strings.Replace(q, "INSERT INTO", "REPLACE INTO", 1), args)
}

func validateZones(a, b *core.DataSource) error {
	source, err := database.NewConfig(a)
	if err != nil {
		return err
	}
	target, err := database.NewConfig(b)
	if err != nil {
		return err
	}
	if source.Params["time_zone"] != target.Params["time_zone"] {
		return errors.New("source and target session time zones must match")
	}
	if source.Collation != "" && target.Collation != "" && source.Collation != target.Collation {
		slog.Warn("configured collations differ", slog.String("source_id", a.Id), slog.String("target_id", b.Id))
	}
	return nil
}

func rowLookup(r *data.RowEvent, projection string) (string, []any, error) {
	table, err := qualifiedTableName(r.Schema, r.Table)
	if err != nil {
		return "", nil, err
	}
	where, args, err := buildPrimaryKeyPredicate(r.Keys, r.After, r.ColumnKinds)
	return "SELECT " + projection + " FROM " + table + " WHERE " + where + " FOR UPDATE", args, err
}

func scanConflict(n int, scan func(...any) error) ([]any, error) {
	values, ptrs := make([]any, n), make([]any, n)
	for i := range values {
		ptrs[i] = &values[i]
	}
	if err := scan(ptrs...); err != nil {
		return nil, err
	}
	return values, nil
}

func conflictFailure(err error) error {
	if strings.HasPrefix(err.Error(), "CONFLICT_UNRESOLVED:") || strings.HasPrefix(err.Error(), "TARGET_WARNING:") {
		return err
	}
	return newDatabaseOperationError("target conflict resolution failed", err)
}
