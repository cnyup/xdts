package engine

import (
	"errors"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (e *Engine) sourcePair(schema, table string) (*runtimev1alpha1.PairConfig, error) {
	id, err := e.sourceRules.SelectSource(schema, table)
	if err != nil || id == "" {
		return nil, err
	}
	pair, ok := e.findPair(id)
	if !ok {
		return nil, errors.New("selected mapping rule is unavailable")
	}
	return pair, nil
}

// validateSourcePair rejects events routed through an overridden default. The
// caller owns the per-batch cache; no metadata survives configuration changes.
func (e *Engine) validateSourcePair(event *datav1alpha1.RowEvent, selected map[ddlTable]string) error {
	name := ddlTable{schema: event.Schema, name: event.Table}
	id, cached := selected[name]
	if !cached {
		var err error
		id, err = e.sourceRules.SelectSource(event.Schema, event.Table)
		if err != nil {
			return err
		}
		selected[name] = id
	}
	if id == "" || id != event.PairId {
		return errors.New("event mapping is not the effective source rule")
	}
	return nil
}
