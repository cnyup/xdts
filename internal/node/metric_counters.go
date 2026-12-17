package node

import (
	"errors"
	"math"
	"strings"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func (n *runtimeOwner) initializeMetricCounters() error {
	if len(n.state.MetricReservations) > stageJournalLimit {
		return errors.New("persisted metric reservations exceed limit")
	}
	if n.state.MetricEpoch == "" {
		if len(n.state.MetricStreams) != 0 || len(n.state.MetricReservations) != 0 {
			return errors.New("persisted metric counters have no runtime epoch")
		}
		n.state.MetricEpoch = metav1.NewID()
	}
	id, err := uuid.Parse(n.state.MetricEpoch)
	if err != nil || id == uuid.Nil() || id.String() != n.state.MetricEpoch {
		return errors.New("invalid persisted metric counter epoch")
	}
	if n.state.MetricStreams == nil {
		n.state.MetricStreams = make(map[string]*telemetryv1alpha1.Metric)
	}
	if n.state.MetricReservations == nil {
		n.state.MetricReservations = make(map[string]*telemetryv1alpha1.Metric)
	}
	for key, value := range n.state.MetricStreams {
		if !n.validMetricSnapshot(value) || key != metricStreamKey(value.PipelineId, value.Stage) {
			return errors.New("invalid persisted metric stream")
		}
	}
	for key, value := range n.state.MetricReservations {
		if !n.validMetricSnapshot(value) {
			return errors.New("invalid persisted metric reservation")
		}
		stream := iproto.CloneMessage(n.state.MetricStreams[metricStreamKey(value.PipelineId, value.Stage)])
		if !journal.ValidKey(key) || !n.validMetricSnapshot(value) || stream.Cumulative == nil || value.CounterSequence > stream.CounterSequence || !stream.Cumulative.AtLeast(value.Cumulative) {
			return errors.New("invalid persisted metric reservation")
		}
	}
	return nil
}

func (n *runtimeOwner) validMetricSnapshot(value *telemetryv1alpha1.Metric) bool {
	if value == nil {
		return false
	}
	stage := strings.ToLower(value.Stage)
	return value.NodeId == n.config.GetId() && metav1.ValidID(value.PipelineId) && (stage == "select" || stage == "extract" || stage == "transform" || stage == "load" || stage == "dry-run") && value.CounterEpoch == n.state.MetricEpoch && value.CounterSequence > 0 && value.Cumulative != nil && value.Counters().Valid() && value.Cumulative.Valid() && value.Cumulative.AtLeast(value.Counters()) && metav1.Time(value.At).Year() >= 1 && metav1.Time(value.At).Year() <= 9999
}

func (n *runtimeOwner) nextMetricSnapshot(metric *telemetryv1alpha1.Metric) (*telemetryv1alpha1.Metric, error) {
	metric = iproto.CloneMessage(metric)
	metric.NodeId = n.config.GetId()
	metric.CounterEpoch = n.state.MetricEpoch
	if metav1.Time(metric.At).IsZero() {
		metric.At = metav1.Timestamp(time.Now().UTC())
	}
	previous := iproto.CloneMessage(n.state.MetricStreams[metricStreamKey(metric.PipelineId, metric.Stage)])
	if previous.CounterSequence == math.MaxUint64 {
		return &telemetryv1alpha1.Metric{}, errors.New("metric sequence exhausted")
	}
	var counters = &telemetryv1alpha1.MetricCounters{}
	if previous.Cumulative != nil {
		counters = iproto.CloneMessage(previous.Cumulative)
	}
	counters, err := counters.Add(metric.Counters())
	if err != nil {
		return &telemetryv1alpha1.Metric{}, err
	}
	metric.CounterSequence, metric.Cumulative = previous.CounterSequence+1, counters
	if !n.validMetricSnapshot(metric) {
		return &telemetryv1alpha1.Metric{}, errors.New("invalid metric counter snapshot")
	}
	return metric, nil
}

// reserveStageMetric reserves a metric after processing succeeds and before publication.
//
// Reserve after successful processing and before writing the stage manifest.
// A failed/chunked journal write retries this same reservation, never adding the
// batch twice. Only unfinished stage saves remain in this bounded work ledger.
func (n *runtimeOwner) reserveStageMetric(key string, metric *telemetryv1alpha1.Metric) (*telemetryv1alpha1.Metric, error) {
	if reserved, exists := n.state.MetricReservations[key]; exists {
		return reserved, nil
	}
	if len(n.state.MetricReservations) >= stageJournalLimit {
		return &telemetryv1alpha1.Metric{}, errors.New("pending stage metric reservations exceed limit")
	}
	metric, err := n.nextMetricSnapshot(metric)
	if err != nil {
		return &telemetryv1alpha1.Metric{}, err
	}
	n.state.MetricStreams[metricStreamKey(metric.PipelineId, metric.Stage)] = iproto.CloneMessage(metric)
	n.state.MetricReservations[key] = iproto.CloneMessage(metric)
	if err := n.save(); err != nil {
		return &telemetryv1alpha1.Metric{}, err
	}
	return metric, nil
}

func (n *runtimeOwner) appendStageTelemetry(request requestMessage) (journal.Record, error) {
	metric, err := n.reserveStageMetric(request.stageKey, request.metric)
	if err != nil {
		return journal.Record{}, err
	}
	return n.appendTelemetryJobs(request.stageRecord, metric, request.status)
}

// appendTelemetryJobs adds the metric and status reports of metric to record.
func (n *runtimeOwner) appendTelemetryJobs(record journal.Record, metric *telemetryv1alpha1.Metric, status *telemetryv1alpha1.NodeStatus) (journal.Record, error) {
	status = n.normalizeTelemetryStatus(status)
	for _, report := range []struct {
		kind  string
		value proto.Message
	}{{runtimev1alpha1.KindMetrics, metric}, {runtimev1alpha1.KindStatus, status}} {
		job, err := n.reportPublication(report.kind, metric.PipelineId, report.value)
		if err != nil {
			return journal.Record{}, err
		}
		record.Jobs = append(record.Jobs, job)
	}
	return record, nil
}

func metricStreamKey(pipeline, stage string) string { return pipeline + "/" + strings.ToLower(stage) }
