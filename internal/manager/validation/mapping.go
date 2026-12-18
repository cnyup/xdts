package validation

import (
	"errors"
	"slices"
	"strings"

	"xdts.io/mysql/internal/engine/mapping"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// Mapping validates every rule even when no pipeline references the configuration.
func Mapping(snapshot *runtimev1alpha1.Snapshot, value *corev1alpha1.Mapping) error {
	if value == nil || strings.TrimSpace(value.Name) == "" || len(value.Name) > 512 {
		return errors.New("mapping name is required and must not exceed 512 bytes")
	}
	rules, err := mapping.Expand(value)
	if err != nil {
		return err
	}
	plans := make(map[string]*mapping.Pair, len(rules))
	for _, rule := range rules {
		for _, table := range []*corev1alpha1.TableConfig{rule.SourceTable, rule.TargetTable} {
			if table == nil || strings.TrimSpace(table.Schema) == "" {
				return errors.New("mapping source and target database names are required")
			}
			for _, key := range table.KeyColumns {
				if !metav1.ValidIdentifier(key) {
					return errors.New("invalid key column")
				}
			}
		}
		for _, column := range rule.Columns {
			if column == nil {
				return errors.New("column mappings must be objects")
			}
		}
		if !slices.Contains([]string{"INCLUDE", "EXCLUDE"}, rule.ColumnMode) {
			return errors.New("invalid column mapping mode")
		}
		if rule.PullWeight < 0 || rule.PullWeight > 1000 || rule.PushWeight < 0 || rule.PushWeight > 1000 {
			return errors.New("mapping weights must be between zero and 1000")
		}
		if strings.HasPrefix(strings.ToLower(rule.SourceTable.Name), "xdts_") || strings.HasPrefix(strings.ToLower(rule.TargetTable.Name), "xdts_") {
			return errors.New("media name uses reserved xdts prefix")
		}
		if _, err := snapshot.ResolvePairScript(rule); err != nil {
			return err
		}
		plan, err := mapping.New(rule)
		if err != nil {
			return err
		}
		plans[rule.Id] = plan
	}
	_, err = mapping.NewRules(plans)
	return err
}
