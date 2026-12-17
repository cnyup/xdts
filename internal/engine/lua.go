package engine

import (
	"context"
	"errors"

	datav1alpha1 "xdts.io/mysql/proto/data/v1alpha1"
)

func (e *Engine) processLua(ctx context.Context, row *datav1alpha1.RowEvent) (*datav1alpha1.RowEvent, bool, error) {
	processor := e.luaProcessors[row.PairId]
	if processor == nil || row.Kind == "ddl" {
		return row, true, nil
	}
	result, keep, err := processor.Process(ctx, row)
	if err != nil || !keep {
		return row, false, err
	}
	if _, _, err := buildRowDML(result, "upsert", "ROW"); err != nil {
		return row, false, errors.New("lua processor returned an invalid sql row")
	}
	return result, true, nil
}
