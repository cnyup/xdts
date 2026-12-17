// JSON adapters for the API messages. Schemas remain defined in generated.proto.
package v1alpha1

import valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"

// MarshalJSON encodes the API JSON representation.
func (v *SystemInfo) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *SystemInfo) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *Node) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *Node) UnmarshalJSON(data []byte) error { return valuev1alpha1.UnmarshalMessageJSON(data, x) }

// MarshalJSON encodes the API JSON representation.
func (x *DataSource) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *DataSource) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *TableConfig) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *TableConfig) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ColumnPair) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ColumnPair) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *DataMediaPair) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *DataMediaPair) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *Channel) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *Channel) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *Position) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *Position) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *PipelineParameters) MarshalJSON() ([]byte, error) {
	return valuev1alpha1.MarshalMessageJSON(v)
}

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *PipelineParameters) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *Pipeline) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *Pipeline) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *AlarmRule) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *AlarmRule) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyCheck) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyCheck) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *User) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *User) UnmarshalJSON(data []byte) error { return valuev1alpha1.UnmarshalMessageJSON(data, x) }

// MarshalJSON encodes the API JSON representation.
func (x *NotificationReceiver) MarshalJSON() ([]byte, error) {
	return valuev1alpha1.MarshalMessageJSON(x)
}

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *NotificationReceiver) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *Script) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *Script) UnmarshalJSON(data []byte) error { return valuev1alpha1.UnmarshalMessageJSON(data, v) }

// MarshalJSON encodes an independent mapping configuration.
func (x *Mapping) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON strictly decodes a mapping configuration.
func (x *Mapping) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes a custom role.
func (v *AccessRole) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes a custom role.
func (v *AccessRole) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}
