// JSON adapters for the API messages. Schemas remain defined in generated.proto.
package v1alpha1

import valuev1alpha1 "xdts.io/mysql/proto/value/v1alpha1"

// MarshalJSON encodes the API JSON representation.
func (v *NodeStatus) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *NodeStatus) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (x *Metric) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *Metric) UnmarshalJSON(data []byte) error { return valuev1alpha1.UnmarshalMessageJSON(data, x) }

// MarshalJSON encodes the API JSON representation.
func (x *MetricCounters) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(x) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (x *MetricCounters) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, x)
}

// MarshalJSON encodes the API JSON representation.
func (v *LogRecord) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *LogRecord) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *AlarmEvent) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *AlarmEvent) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *AuditRecord) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *AuditRecord) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *TableMetric) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *TableMetric) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyKey) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyKey) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyCounts) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyCounts) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyProblem) MarshalJSON() ([]byte, error) {
	return valuev1alpha1.MarshalMessageJSON(v)
}

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyProblem) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyCycle) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyCycle) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyRepair) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyRepair) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyRepairCommand) MarshalJSON() ([]byte, error) {
	return valuev1alpha1.MarshalMessageJSON(v)
}

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyRepairCommand) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyState) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyState) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencySample) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencySample) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}

// MarshalJSON encodes the API JSON representation.
func (v *ConsistencyResult) MarshalJSON() ([]byte, error) { return valuev1alpha1.MarshalMessageJSON(v) }

// UnmarshalJSON decodes and validates the API JSON representation.
func (v *ConsistencyResult) UnmarshalJSON(data []byte) error {
	return valuev1alpha1.UnmarshalMessageJSON(data, v)
}
