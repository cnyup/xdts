package mapping

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"strings"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// Expand materializes one public mapping as independently owned table rules.
// Table-scoped columns override its default route without sharing row metadata.
func Expand(value *corev1alpha1.Mapping) ([]*corev1alpha1.DataMediaPair, error) {
	if value == nil || value.SourceTable == nil || value.TargetTable == nil {
		return nil, errors.New("mapping source and target tables are required")
	}
	base := &corev1alpha1.DataMediaPair{Id: value.Id, Description: value.Description,
		SourceTable: value.SourceTable.DeepCopy(), TargetTable: value.TargetTable.DeepCopy(),
		ColumnMode: value.ColumnMode, PullWeight: value.PullWeight, PushWeight: value.PushWeight,
		ScriptId: value.ScriptId}
	base.DefaultTableNames()
	selectors := base.DeepCopy()
	selectors.SourceTable.KeyColumns, selectors.TargetTable.KeyColumns = nil, nil
	plan, err := New(selectors)
	if err != nil {
		return nil, err
	}
	if len(value.Columns) > 1024 {
		return nil, errors.New("column mapping exceeds 1024 rules")
	}
	groups := make(map[string]*corev1alpha1.DataMediaPair)
	for _, column := range value.Columns {
		if column == nil {
			return nil, errors.New("column mappings must be objects")
		}
		if !literalTable(column.SourceTable) || !literalTable(column.TargetTable) {
			return nil, errors.New("column mappings require explicit source and target table names")
		}
		if !plan.MatchesSourceTable(column.SourceTable) || !plan.MatchesTargetTable(column.TargetTable) {
			return nil, errors.New("column mapping table is outside its mapping route")
		}
		key := strings.ToLower(column.SourceTable)
		rule := groups[key]
		if rule == nil {
			rule = base.DeepCopy()
			rule.Id = fmt.Sprintf("%x", sha256.Sum256([]byte(value.Id+"/table/"+key)))
			rule.SourceTable.Name, rule.TargetTable.Name = column.SourceTable, column.TargetTable
			groups[key] = rule
		} else if !strings.EqualFold(rule.TargetTable.Name, column.TargetTable) {
			return nil, errors.New("columns from one source table must use the same target table")
		}
		copy := column.DeepCopy()
		copy.SourceTable, copy.TargetTable = "", ""
		rule.Columns = append(rule.Columns, copy)
	}
	rules := []*corev1alpha1.DataMediaPair{}
	if len(groups) == 0 || plan.table.source.kind != "single" {
		rules = append(rules, base)
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		rules = append(rules, groups[key])
	}
	return rules, nil
}

func literalTable(name string) bool {
	// '$' is a pattern operator in media selectors, even though SQL allows it.
	return metav1.ValidIdentifier(name) && !strings.Contains(name, "$")
}

// ExpandAll composes pipeline selections while keeping an explicit table
// mapping authoritative over the columns of a selected default mapping.
func ExpandAll(values []*corev1alpha1.Mapping) ([]*corev1alpha1.DataMediaPair, error) {
	explicit := make(map[sourceName]bool)
	for _, value := range values {
		if value != nil && value.SourceTable != nil && literalTable(value.SourceTable.Schema) && literalTable(value.SourceTable.Name) {
			explicit[sourceName{strings.ToLower(value.SourceTable.Schema), strings.ToLower(value.SourceTable.Name)}] = true
		}
	}
	var result []*corev1alpha1.DataMediaPair
	for _, value := range values {
		rules, err := Expand(value)
		if err != nil {
			return nil, err
		}
		isExplicit := literalTable(value.SourceTable.Schema) && literalTable(value.SourceTable.Name)
		for _, rule := range rules {
			key := sourceName{strings.ToLower(rule.SourceTable.Schema), strings.ToLower(rule.SourceTable.Name)}
			if !isExplicit && rule.Id != value.Id && explicit[key] {
				continue
			}
			result = append(result, rule)
		}
	}
	return result, nil
}
