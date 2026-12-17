package validation

import (
	"errors"

	"google.golang.org/protobuf/proto"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// MetadataResult enforces metadata response size and identifier length limits.
func MetadataResult(value *runtimev1alpha1.MetadataResult) error {
	if value == nil {
		return nil
	}
	if proto.Size(value) > runtimev1alpha1.MaxWireSize {
		return errors.New("metadata response exceeds wire size limit")
	}
	if len(value.Schemas) > 10000 || len(value.Tables) > 10000 || len(value.Columns) > 10000 {
		return errors.New("metadata response exceeds item limit")
	}
	for _, name := range value.Schemas {
		if len(name) > 256 {
			return errors.New("metadata name exceeds limit")
		}
	}
	for _, table := range value.Tables {
		if len(table.Name) > 256 || len(table.Schema) > 256 {
			return errors.New("metadata table exceeds limit")
		}
	}
	for _, column := range value.Columns {
		// COLUMN_TYPE contains the complete ENUM/SET definition, rather than
		// an identifier. Its size is bounded by the whole response above.
		if len(column.Name) > 256 {
			return errors.New("metadata column exceeds limit")
		}
	}
	return nil
}
