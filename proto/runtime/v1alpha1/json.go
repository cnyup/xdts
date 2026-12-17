// JSON adapters for the API messages. Schemas remain defined in generated.proto.
package v1alpha1

import valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"

// MarshalJSON encodes the API JSON representation.
func (v *Command) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *Command) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *FullSyncProgress) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *FullSyncProgress) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *Snapshot) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *Snapshot) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *PairConfig) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *PairConfig) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *PipelineConfig) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *PipelineConfig) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *PipelineConfigRevision) MarshalJSON() ([]byte, error) {
	return valuev1alpha1.MarshalMessageJSON(v)
}

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *PipelineConfigRevision) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *RuntimeConfig) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *RuntimeConfig) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *Ack) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *Ack) UnmarshalJSON(data []byte) error { return valuev1alpha1.UnmarshalMessageJSON(data, v) }

// MarshalJSON encodes the API JSON representation.
func (v *Hello) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *Hello) UnmarshalJSON(data []byte) error { return valuev1alpha1.UnmarshalMessageJSON(data, v) }

// MarshalJSON encodes the API JSON representation.
func (v *PipelineControl) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *PipelineControl) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *MetadataResult) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *MetadataResult) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *TableMetadata) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *TableMetadata) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ColumnMetadata) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ColumnMetadata) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *Request) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *Request) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *Response) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *Response) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes DeliveryResult in its JSON representation.
func (v *DeliveryResult) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON strictly decodes the message JSON representation.
func (v *DeliveryResult) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}
