package v1alpha1

// DefaultTableNames makes omitted table names explicit before a mapping is stored.
// Source and target schemas remain required and are validated by their owners.
func (x *DataMediaPair) DefaultTableNames() {
	if x == nil {
		return
	}
	for _, table := range []*TableConfig{x.SourceTable, x.TargetTable} {
		if table != nil && table.Name == "" {
			table.Name = "*"
		}
	}
}
