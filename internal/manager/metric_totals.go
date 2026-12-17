package manager

import (
	"errors"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/manager/validation"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func (m *Manager) ownsMetricStage(metric *telemetryv1alpha1.Metric, revision uint64) bool {
	stage := strings.ToUpper(metric.Stage)
	if stage == "DRY-RUN" {
		stage = "LOAD"
	}
	for _, pipeline := range m.state.Snapshot.Pipelines {
		if pipeline.Id == metric.PipelineId {
			if validation.NodeOwnsPipelineStage(pipeline, metric.NodeId, stage) {
				return true
			}
		}
	}
	inForce := m.configurationAt(metric.PipelineId, revision)
	return inForce != nil && validation.NodeOwnsPipelineStage(iproto.CloneMessage(inForce.Config.Pipeline), metric.NodeId, stage)
}

func (m *Manager) validateMetricTotals() error {
	if m.state.MetricTotalsSince.IsZero() {
		return errors.New("persisted cumulative metrics have no tracking origin")
	}
	for key, value := range m.state.MetricTotals {
		if key != statemodel.MetricStreamKey(value) || !value.Counters().Valid() || value.Cumulative != nil || !statemodel.ValidUUID(value.CounterEpoch) || value.CounterSequence == 0 || !slices.Contains([]string{"select", "extract", "transform", "load", "dry-run"}, strings.ToLower(value.Stage)) {
			return errors.New("invalid persisted cumulative metric stream")
		}
	}
	for _, metric := range m.state.Snapshot.Metrics {
		if err := validation.MetricReport(metric); err != nil {
			return errors.New("invalid retained pipeline metric")
		}
	}
	if m.state.MetricTotals == nil {
		m.state.MetricTotals = make(map[string]*telemetryv1alpha1.Metric)
	}
	return nil
}

// accumulateMetric updates totals from node counters without double-counting repeated reports.
//
// Nodes report both a batch delta and a monotonic cumulative snapshot.
// Retaining one high water mark per runtime epoch bounds state by streams and
// runtime replacements, rather than the number of reports or idle heartbeats.
func (m *Manager) accumulateMetric(metric *telemetryv1alpha1.Metric) (bool, error) {
	metric = iproto.CloneMessage(metric)
	if err := validation.MetricReport(metric); err != nil {
		return false, err
	}
	if m.state.MetricTotals == nil {
		m.state.MetricTotals = make(map[string]*telemetryv1alpha1.Metric)
	}
	key := statemodel.MetricStreamKey(metric)
	previous := iproto.CloneMessage(m.state.MetricTotals[key])
	if metric.CounterSequence == previous.CounterSequence && !proto.Equal(metric.Cumulative, previous.Counters()) {
		return false, errors.New("cumulative metric sequence reused with different counters")
	}
	if metric.CounterSequence <= previous.CounterSequence {
		return false, nil
	}
	minimum, err := previous.Counters().Add(metric.Counters())
	if err != nil || !metric.Cumulative.AtLeast(minimum) {
		return false, errors.New("cumulative metric counters regressed")
	}
	metric.SetCounters(metric.Cumulative)
	metric.Cumulative, metric.Tables = nil, nil
	metric.SelectMs, metric.ExtractMs, metric.TransformMs, metric.LoadMs = 0, 0, 0, 0
	combined := metric.Counters()
	for existingKey, existing := range m.state.MetricTotals {
		if existingKey != key && existing.NodeId == metric.NodeId && existing.PipelineId == metric.PipelineId && strings.EqualFold(existing.Stage, metric.Stage) {
			var err error
			combined, err = combined.Add(existing.Counters())
			if err != nil {
				return false, err
			}
		}
	}
	m.state.MetricTotals[key] = iproto.CloneMessage(metric)
	return true, nil
}

func (m *Manager) handleMetricTotalsRequest() *runtimev1alpha1.Response {
	streams := make(map[string]*telemetryv1alpha1.Metric)
	for _, total := range m.state.MetricTotals {
		key := statemodel.MetricStageKey(total)
		metric := iproto.CloneMessage(streams[key])
		counters, err := metric.Counters().Add(total.Counters())
		if err != nil {
			return resources.Failure(500, "cumulative metric counters exceed supported bounds")
		}
		if metric.At == nil || metav1.Time(total.At).After(metav1.Time(metric.At)) {
			metric = iproto.CloneMessage(total)
		}
		metric.SetCounters(counters)
		metric.CounterEpoch, metric.CounterSequence, metric.Cumulative = "", 0, nil
		streams[key] = iproto.CloneMessage(metric)
	}
	keys := make([]string, 0, len(streams))
	for key := range streams {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	response := &apiv1alpha1.MetricTotalsResponse{Metrics: make([]*telemetryv1alpha1.Metric, 0, len(keys)), Since: metav1.Timestamp(m.state.MetricTotalsSince)}
	for _, key := range keys {
		response.Metrics = append(response.Metrics, streams[key])
	}
	return resources.Success(200, response)
}
