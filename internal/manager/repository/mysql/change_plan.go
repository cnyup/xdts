package mysql

import (
	"errors"
	"math"
	"reflect"
	"sort"
	"uuid"

	"gorm.io/gorm"
)

// appendOnlyRow marks rows whose payload never changes once its record key is
// committed, such as archived pipeline configuration revisions. Planning reuses
// the committed baseline for these rows when their position is unchanged,
// instead of comparing every payload.
type appendOnlyRow interface {
	appendOnly()
}

type tableChanges struct {
	model   Row
	inserts []Row
	updates []Row
	deletes []string
}

type rowChangePlan struct {
	tables []tableChanges
	next   map[string]map[string]Row
}

func (p rowChangePlan) empty() bool {
	for _, table := range p.tables {
		if len(table.inserts)+len(table.updates)+len(table.deletes) != 0 {
			return false
		}
	}
	return true
}

func (r *Repository) planRowChanges(encoded []Row) (rowChangePlan, error) {
	models, err := r.rowRegistry()
	if err != nil {
		return rowChangePlan{}, err
	}
	modelByTable := make(map[string]Row, len(models))
	for _, model := range models {
		modelByTable[model.TableName()] = model
	}
	groups := make(map[string][]Row, len(models))
	for _, row := range encoded {
		if row == nil || reflect.ValueOf(row).Kind() != reflect.Pointer || reflect.ValueOf(row).IsNil() || row.ormBase() == nil {
			return rowChangePlan{}, errors.New("nil manager domain row")
		}
		table := row.TableName()
		if modelByTable[table] == nil || reflect.TypeOf(modelByTable[table]) != reflect.TypeOf(row) {
			return rowChangePlan{}, errors.New("unknown manager domain row")
		}
		groups[table] = append(groups[table], row)
	}
	for table := range r.committed {
		if modelByTable[table] == nil {
			return rowChangePlan{}, errors.New("unknown committed manager domain table")
		}
	}
	plan := rowChangePlan{next: make(map[string]map[string]Row, len(models))}
	for _, model := range models {
		table := model.TableName()
		old := r.committed[table]
		rows := groups[table]
		next := make(map[string]Row, len(rows))
		var maxSequence uint64
		for _, row := range old {
			if row.ormBase().Sequence > maxSequence {
				maxSequence = row.ormBase().Sequence
			}
		}
		var previousSequence uint64
		reorder := false
		for i, row := range rows {
			// Nested values are read-only and may be borrowed from the owner.
			// Copy the row before assigning SQL identities; changed rows are
			// deep-copied below before entering the retained plan.
			value := reflect.New(reflect.TypeOf(row).Elem())
			value.Elem().Set(reflect.ValueOf(row).Elem())
			row = value.Interface().(Row)
			rows[i] = row
			base := row.ormBase()
			if base.RecordKey == "" || len(base.RecordKey) > 512 || next[base.RecordKey] != nil {
				return rowChangePlan{}, errors.New("invalid or duplicate manager domain record key")
			}
			if previous := old[base.RecordKey]; previous != nil {
				// SQL identities and timestamps are absent from domain snapshots.
				*base = *previous.ormBase()
			} else {
				if maxSequence == math.MaxUint64 {
					return rowChangePlan{}, errors.New("manager domain sequence exhausted")
				}
				maxSequence++
				base.ID = uuid.NewV7()
				base.Sequence = maxSequence
			}
			if base.Sequence <= previousSequence {
				reorder = true
			}
			previousSequence = base.Sequence
			next[base.RecordKey] = row
		}
		if reorder {
			for i, row := range rows {
				row.ormBase().Sequence = uint64(i) + 1
			}
		}
		changes := tableChanges{model: model}
		for key := range old {
			if next[key] == nil {
				changes.deletes = append(changes.deletes, key)
			}
		}
		sort.Strings(changes.deletes)
		for _, row := range rows {
			key := row.ormBase().RecordKey
			previous := old[key]
			if previous != nil && (isAppendOnly(row) && row.ormBase().Sequence == previous.ormBase().Sequence || rowsEqual(previous, row)) {
				// The repository exclusively owns this immutable baseline. Reuse
				// unchanged rows; only committed plans replace the baseline map.
				next[key] = previous
				continue
			}
			owned := row.DeepCopyRow()
			next[key] = owned
			if previous == nil {
				changes.inserts = append(changes.inserts, owned)
			} else {
				changes.updates = append(changes.updates, owned)
			}
		}
		plan.tables = append(plan.tables, changes)
		plan.next[table] = next
	}
	return plan, nil
}

func (p rowChangePlan) apply(tx *gorm.DB, r *Repository) error {
	// Remove only rows absent from the candidate state. Doing this first also
	// permits a deleted resource's unique name to be reused in this transaction.
	for _, table := range p.tables {
		for start := 0; start < len(table.deletes); start += 200 {
			keys := table.deletes[start:min(start+200, len(table.deletes))]
			if err := tx.Unscoped().Where("record_key IN ?", keys).Delete(table.model).Error; err != nil {
				return err
			}
		}
	}
	for _, table := range p.tables {
		for _, plain := range table.updates {
			row, err := r.encryptedCopy(plain)
			if err != nil {
				return err
			}
			// Encrypted inserts are timestamped on a copy. Never send the
			// baseline's zero creation time back to a strict MySQL server.
			result := tx.Model(table.model).Where("record_key = ?", row.ormBase().RecordKey).
				Select("*").Omit("ID", "RecordKey", "CreatedAt").Updates(row)
			if result.Error != nil {
				return result.Error
			}
		}
		if len(table.inserts) == 0 {
			continue
		}
		values := reflect.MakeSlice(reflect.SliceOf(reflect.TypeOf(table.model)), len(table.inserts), len(table.inserts))
		for i, plain := range table.inserts {
			row, err := r.encryptedCopy(plain)
			if err != nil {
				return err
			}
			values.Index(i).Set(reflect.ValueOf(row))
		}
		if err := tx.CreateInBatches(values.Interface(), 100).Error; err != nil {
			return err
		}
	}
	return nil
}

func isAppendOnly(row Row) bool {
	_, ok := row.(appendOnlyRow)
	return ok
}

func copyCommittedRows(rows []Row) (map[string]map[string]Row, error) {
	byTable := make(map[string]map[string]Row)
	ids := make(map[string]map[uuid.UUID]bool)
	sequences := make(map[string]map[uint64]bool)
	for _, row := range rows {
		if row == nil || reflect.ValueOf(row).Kind() != reflect.Pointer || reflect.ValueOf(row).IsNil() {
			return nil, errors.New("nil manager domain row")
		}
		base := row.ormBase()
		table := row.TableName()
		if base == nil || base.ID == uuid.Nil() || base.RecordKey == "" || len(base.RecordKey) > 512 || base.Sequence == 0 {
			return nil, errors.New("invalid manager domain row identity")
		}
		if byTable[table] == nil {
			byTable[table] = make(map[string]Row)
			ids[table] = make(map[uuid.UUID]bool)
			sequences[table] = make(map[uint64]bool)
		}
		if byTable[table][base.RecordKey] != nil || ids[table][base.ID] || sequences[table][base.Sequence] {
			return nil, errors.New("duplicate manager domain row identity")
		}
		copy := row.DeepCopyRow()
		byTable[table][base.RecordKey] = copy
		ids[table][base.ID] = true
		sequences[table][base.Sequence] = true
	}
	return byTable, nil
}
