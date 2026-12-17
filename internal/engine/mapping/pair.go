// Package mapping compiles immutable media and row transformation plans. It owns
// rule metadata, not database connections, source positions or worker state.
package mapping

import (
	"errors"
	"strings"

	"xdts.io/mysql/internal/engine/row"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

// Pair owns one compiled mapping. Concurrent calls only read its independently
// copied rules; each caller retains exclusive ownership of mutable row values.
type Pair struct {
	schema, table          mediaMapping
	columns                []columnRule
	columnMode             string
	sourceKeys, targetKeys []string
}

// MatchesSource checks both source dimensions with compiled matchers.
func (p *Pair) MatchesSource(schema, table string) bool {
	return p.schema.source.matches(schema) && p.table.source.matches(table)
}

// MatchesSourceSchema checks the schema matcher used by control-table isolation.
func (p *Pair) MatchesSourceSchema(schema string) bool { return p.schema.source.matches(schema) }

// MatchesSourceTable checks the table selector without its schema dimension.
func (p *Pair) MatchesSourceTable(table string) bool { return p.table.source.matches(table) }

// MatchesTargetTable checks the target table range for table-scoped columns.
func (p *Pair) MatchesTargetTable(table string) bool { return p.table.target.matches(table) }

// MatchesTarget checks both configured target dimensions.
func (p *Pair) MatchesTarget(schema, table string) bool {
	return p.schema.target.matches(schema) && p.table.target.matches(table)
}

// SourceKeys returns independent configured primary-key metadata.
func (p *Pair) SourceKeys() []string { return append([]string(nil), p.sourceKeys...) }

// MapNames renders both target dimensions using the same plan used for validation.
func (p *Pair) MapNames(schema, table string) (string, string, error) {
	mappedSchema, err := p.schema.mapName(schema)
	if err != nil {
		return "", "", err
	}
	mappedTable, err := p.table.mapName(table)
	return mappedSchema, mappedTable, err
}

// MapColumns creates fresh metadata and value maps while borrowing scalar values
// from the caller-owned row. No input reference is retained in the Pair.
func (p *Pair) MapColumns(event *datav1alpha1.RowEvent) (*datav1alpha1.RowEvent, error) {
	mapped, err := mapEventColumnsWithRules(event, p.columns, p.columnMode)
	if err != nil {
		return event, err
	}
	if len(p.targetKeys) > 0 && !row.SameColumnSet(mapped.Keys, p.targetKeys) {
		return event, errors.New("mapped primary keys do not match configured target keys")
	}
	return mapped, nil
}

// New compiles media patterns, column selection and key metadata.
// Only mapping fields are retained; source credentials and processor configuration are not stored.
func New(pair *corev1alpha1.DataMediaPair) (*Pair, error) {
	if pair == nil || pair.SourceTable == nil || pair.TargetTable == nil {
		return nil, errors.New("mapping source and target tables are required")
	}
	source, target := pair.SourceTable, pair.TargetTable
	if strings.TrimSpace(source.Schema) == "" || strings.TrimSpace(target.Schema) == "" {
		return nil, errors.New("mapping source and target database names are required")
	}
	schema, err := compileMedia(source.Schema, target.Schema)
	if err != nil {
		return nil, err
	}
	schema.source.userSchemas = true
	table, err := compileMedia(source.Name, target.Name)
	if err != nil {
		return nil, err
	}
	columns, err := compileColumnRules(pair.Columns, pair.ColumnMode)
	if err != nil {
		return nil, err
	}
	p := &Pair{schema: schema, table: table, columns: columns, columnMode: pair.ColumnMode,
		sourceKeys: append([]string(nil), source.KeyColumns...), targetKeys: append([]string(nil), target.KeyColumns...)}
	if len(p.sourceKeys) > 0 {
		if _, err = p.MapColumns(&datav1alpha1.RowEvent{Keys: p.sourceKeys}); err != nil {
			return nil, err
		}
	}
	return p, nil
}
