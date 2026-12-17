package mapping

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

type sourceName struct{ schema, table string }

type defaultRule struct {
	id   string
	plan *Pair
}

// Rules owns immutable source selection indexes. A concrete schema and table
// override default patterns; overlapping defaults never depend on list order.
type Rules struct {
	tables   map[sourceName]string
	patterns []defaultRule
	defaults []defaultRule
}

func (pattern mediaPattern) patternKey() string {
	if pattern.expression != nil {
		// Preserve regex escapes: case folding would conflate \d and \D.
		return "expression:" + pattern.expression.String()
	}
	return pattern.kind + ":" + strings.ToLower(strings.Join(pattern.values, "\x00"))
}

// SelectSource returns the sole effective rule ID, or an empty ID for an
// unassigned source table. A single-table rule replaces the entire default rule.
func (r *Rules) SelectSource(schema, table string) (string, error) {
	if id := r.tables[sourceName{strings.ToLower(schema), strings.ToLower(table)}]; id != "" {
		return id, nil
	}
	selected := ""
	for _, rule := range r.patterns {
		if !rule.plan.MatchesSource(schema, table) {
			continue
		}
		if selected != "" {
			return "", fmt.Errorf("multiple table mapping rules match source table %s.%s", schema, table)
		}
		selected = rule.id
	}
	if selected != "" {
		return selected, nil
	}
	for _, rule := range r.defaults {
		if !rule.plan.MatchesSource(schema, table) {
			continue
		}
		if selected != "" {
			return "", fmt.Errorf("multiple default mapping rules match source table %s.%s", schema, table)
		}
		selected = rule.id
	}
	return selected, nil
}

// NewRules indexes independently compiled plans and rejects repeated source
// selectors regardless of their targets, columns, keys, scripts or weights.
func NewRules(plans map[string]*Pair) (*Rules, error) {
	rules := &Rules{tables: make(map[sourceName]string)}
	seen := make(map[sourceName]string)
	ids := make([]string, 0, len(plans))
	for id := range plans {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		plan := plans[id]
		if id == "" || plan == nil {
			return nil, errors.New("mapping identity and plan are required")
		}
		key := sourceName{plan.schema.source.patternKey(), plan.table.source.patternKey()}
		if previous, exists := seen[key]; exists {
			return nil, fmt.Errorf("mapping rules %q and %q have the same source selector", previous, id)
		}
		seen[key] = id
		if plan.schema.source.kind == "single" && plan.table.source.kind == "single" {
			name := sourceName{strings.ToLower(plan.schema.source.values[0]), strings.ToLower(plan.table.source.values[0])}
			rules.tables[name] = id
			continue
		}
		if plan.table.source.kind == "single" {
			rules.patterns = append(rules.patterns, defaultRule{id: id, plan: plan})
			continue
		}
		rules.defaults = append(rules.defaults, defaultRule{id: id, plan: plan})
	}
	return rules, nil
}
