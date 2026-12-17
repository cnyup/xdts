package v1alpha1

import (
	"errors"
	"math"
)

// Counters returns the metric's processing counts as a value.
func (x *Metric) Counters() *MetricCounters {
	return &MetricCounters{Selected: x.GetSelected(), Extracted: x.GetExtracted(), Transformed: x.GetTransformed(), Loaded: x.GetLoaded(), Failed: x.GetFailed(), Skipped: x.GetSkipped(), Bytes: x.GetBytes()}
}

// SetCounters replaces the metric's processing counts without changing
// its timings or cumulative report. It does not validate c.
func (x *Metric) SetCounters(c *MetricCounters) {
	x.Selected, x.Extracted, x.Transformed, x.Loaded, x.Failed, x.Skipped, x.Bytes = c.Selected, c.Extracted, c.Transformed, c.Loaded, c.Failed, c.Skipped, c.Bytes
}

// Valid reports whether every counter is nonnegative.
func (x *MetricCounters) Valid() bool {
	return x.Selected >= 0 && x.Extracted >= 0 && x.Transformed >= 0 && x.Loaded >= 0 && x.Failed >= 0 && x.Skipped >= 0 && x.Bytes >= 0
}

// AtLeast reports whether every counter is at least its corresponding previous
// value. It does not validate either set of counters.
func (x *MetricCounters) AtLeast(previous *MetricCounters) bool {
	return x.Selected >= previous.Selected && x.Extracted >= previous.Extracted && x.Transformed >= previous.Transformed && x.Loaded >= previous.Loaded && x.Failed >= previous.Failed && x.Skipped >= previous.Skipped && x.Bytes >= previous.Bytes
}

// Add returns the component-wise sum without modifying either operand.
// Negative counters or int64 overflow return a zero result and an error.
func (x *MetricCounters) Add(delta *MetricCounters) (*MetricCounters, error) {
	if !x.Valid() || !delta.Valid() || x.Selected > math.MaxInt64-delta.Selected || x.Extracted > math.MaxInt64-delta.Extracted || x.Transformed > math.MaxInt64-delta.Transformed || x.Loaded > math.MaxInt64-delta.Loaded || x.Failed > math.MaxInt64-delta.Failed || x.Skipped > math.MaxInt64-delta.Skipped || x.Bytes > math.MaxInt64-delta.Bytes {
		return &MetricCounters{}, errors.New("metric counters exceed supported bounds")
	}
	return &MetricCounters{Selected: x.Selected + delta.Selected, Extracted: x.Extracted + delta.Extracted, Transformed: x.Transformed + delta.Transformed, Loaded: x.Loaded + delta.Loaded, Failed: x.Failed + delta.Failed, Skipped: x.Skipped + delta.Skipped, Bytes: x.Bytes + delta.Bytes}, nil
}
