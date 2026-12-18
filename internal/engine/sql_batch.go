package engine

import (
	"context"
	"errors"
	"strings"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

// weightedGroup contains one complete transaction, ordered for the target.
type weightedGroup struct {
	identity string
	rows     []*datav1alpha1.RowEvent
}

// loadGroups applies transactions in source order with one target commit and receipt per group.
func (e *Engine) loadGroups(ctx context.Context, groups []weightedGroup) error {
	for _, group := range groups {
		if e.limits != nil {
			if err := e.limits.rows.wait(ctx, e.config.Pipeline.Parameters.MaxEventsPerSecond, len(group.rows)); err != nil {
				return err
			}
		}
		if err := e.loadRows(ctx, group.identity, group.rows); err != nil {
			return err
		}
	}
	return nil
}

// Preserve the original transaction identity across rebatching. Push weights
// change only statement order. A batch without transaction IDs is one snapshot chunk.
func (e *Engine) weightedGroups(batch *datav1alpha1.DataBatch) ([]weightedGroup, error) {
	var groups []weightedGroup
	seen := make(map[string]bool)
	for i := 0; i < len(batch.Events); {
		first := batch.Events[i]
		id := first.TransactionId
		if id == "" {
			id = batch.Id
		}
		if seen[id] {
			return nil, errors.New("source transaction events are not contiguous")
		}
		seen[id] = true
		end := i
		var target string
		for end < len(batch.Events) && batch.Events[end].TransactionId == first.TransactionId {
			item := batch.Events[end]
			pair, ok := e.findPair(item.PairId)
			if !ok || pair.Target == nil {
				return nil, errors.New("row event refers to unknown target")
			}
			if end > i && target != pair.Target.Id {
				return nil, errors.New("one transaction cannot span multiple targets")
			}
			target = pair.Target.Id
			end++
		}
		groups = append(groups, weightedGroup{identity: id, rows: e.orderRowsByWeight(batch.Events[i:end], false)})
		i = end
	}
	return groups, nil
}

// sameInsertRun keeps fallback rows together without swallowing an adjacent
// INSERT run. buildInsertGroup still checks exact generated SQL and policy.
func sameInsertRun(first, next *datav1alpha1.RowEvent) bool {
	if first.Kind != "insert" || next.Kind != "insert" {
		return first.Kind != "insert" && next.Kind != "insert"
	}
	if first.Schema != next.Schema || first.Table != next.Table || len(first.After) != len(next.After) {
		return false
	}
	for column := range first.After {
		if _, ok := next.After[column]; !ok {
			return false
		}
	}
	return true
}

// buildInsertGroup combines only adjacent, identical MySQL INSERT shapes. It never
// sorts rows or mixes tables, policies, updates, deletes or source transactions.
func buildInsertGroup(events []*datav1alpha1.RowEvent, policy, syncMode string) (string, []any, error) {
	if len(events) < 2 || strings.EqualFold(policy, "ignore") || strings.EqualFold(policy, "overwrite") || strings.EqualFold(policy, "lua") {
		return "", nil, nil
	}
	var original, prefix, tuple, suffix string
	args := make([]any, 0)
	for index, event := range events {
		if event.Kind != "insert" {
			return "", nil, nil
		}
		query, rowArgs, err := buildRowDML(event, policy, syncMode)
		if err != nil {
			return "", nil, err
		}
		if index == 0 {
			original = query
			_, after, ok := strings.Cut(query, ") VALUES (")
			if !ok {
				return "", nil, nil
			}
			values, tail, ok := strings.Cut(after, ")")
			if !ok {
				return "", nil, nil
			}
			prefix = query[:len(query)-len(after)]
			tuple = values + ")"
			suffix = tail
		} else if query != original {
			return "", nil, nil
		}
		args = append(args, rowArgs...)
	}
	return prefix + strings.Repeat(tuple+",(", len(events)-1) + tuple + suffix, args, nil
}
