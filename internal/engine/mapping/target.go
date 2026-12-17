package mapping

import (
	"errors"
	"strings"

	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
	valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"
)

// TargetOptions selects explicit target value conversion.
type TargetOptions struct{ ConvertValues bool }

// TransformTargetColumns converts a worker-owned row using invocation-local target
// metadata. It does not retain either input or publish it across concurrency boundaries.
func (options TargetOptions) TransformTargetColumns(event *datav1alpha1.RowEvent, types map[string]string) (*datav1alpha1.RowEvent, error) {
	event = iproto.CloneMessage(event)
	names := make(map[string]bool)
	for _, name := range event.Columns {
		names[name] = true
	}
	for name := range event.Before {
		names[name] = true
	}
	for name := range event.After {
		names[name] = true
	}
	for _, key := range event.Keys {
		names[key] = true
	}
	if event.ColumnKinds == nil {
		event.ColumnKinds = make(map[string]string)
	}
	for name := range names {
		targetKind, exists := types[strings.ToLower(name)]
		if !exists {
			return event, errors.New("mapped target column does not exist")
		}
		if !options.ConvertValues {
			continue
		}
		sourceKind := event.ColumnKinds[name]
		for _, values := range []map[string]*valuev1alpha1.SQLValue{event.Before, event.After} {
			if value, ok := values[name]; ok {
				converted, err := (sqlvalue.Codec{}).ConvertTarget(value, sourceKind, targetKind)
				if err != nil {
					return event, err
				}
				encoded, err := valuev1alpha1.NewSQLValue(converted)
				if err != nil {
					return event, err
				}
				values[name] = encoded
			}
		}
		event.ColumnKinds[name] = targetKind
	}
	return event, nil
}
