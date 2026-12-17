package node

import (
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/node/journal"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func (n *runtimeOwner) reportTelemetry(request requestMessage) error {
	request = request.withDefaults()
	if strings.EqualFold(request.status.Stage, "select") && strings.EqualFold(request.status.Status, "running") && request.control.Initialized {
		current := iproto.CloneMessage(n.state.Controls[request.status.PipelineId])
		if current.Generation != request.control.Generation || current.Leadership != request.control.Leadership || current.Epoch != request.control.Epoch {
			return errors.New("selector telemetry belongs to an expired claim")
		}
	}
	if strings.EqualFold(request.status.Stage, "select") && strings.EqualFold(request.status.Status, "running") {
		control := request.control.DeepCopy()
		// Selection is owner-private worker state, not part of the snapshot.
		// It remains current even if report persistence later fails.
		n.selected[request.status.PipelineId] = iproto.CloneMessage(control)
	}
	request.metric.NodeId = n.config.GetId()
	if request.metric.Stage == "" {
		request.metric.Stage = strings.ToLower(request.status.Stage)
	}
	request.status = n.normalizeTelemetryStatus(request.status)
	if metav1.Time(request.metric.At).IsZero() {
		request.metric.At = metav1.Timestamp(time.Now().UTC())
	}
	if metav1.Time(request.status.At).IsZero() {
		request.status.At = metav1.Timestamp(time.Now().UTC())
	}
	metric, err := n.nextMetricSnapshot(request.metric)
	if err != nil {
		return err
	}
	request.metric = iproto.CloneMessage(metric)
	jobs := make([]journal.Publication, 0, 2)
	add := func(kind, pipeline string, payload proto.Message) error {
		job, err := n.reportPublication(kind, pipeline, payload)
		if err != nil {
			return err
		}
		jobs = append(jobs, job)
		return nil
	}
	if err := add(runtimev1alpha1.KindMetrics, request.metric.PipelineId, request.metric); err != nil {
		return err
	}
	if err := add(runtimev1alpha1.KindStatus, request.status.PipelineId, request.status); err != nil {
		return err
	}
	// No persistent fields changed above. Commit both independently encoded
	// reports together, then let the publisher observe their immutable bodies.
	before := n.state
	streams := make(map[string]*telemetryv1alpha1.Metric, len(n.state.MetricStreams)+1)
	for key, value := range n.state.MetricStreams {
		streams[key] = iproto.CloneMessage(value)
	}
	streams[metricStreamKey(metric.PipelineId, metric.Stage)] = iproto.CloneMessage(metric)
	n.state.MetricStreams = streams
	if err := n.persistReports(jobs); err != nil {
		n.state = before
		return err
	}
	return nil
}

func (n *runtimeOwner) normalizeTelemetryStatus(status *telemetryv1alpha1.NodeStatus) *telemetryv1alpha1.NodeStatus {
	status = iproto.CloneMessage(status)
	status.NodeId = n.config.GetId()
	if pc, exists := n.pipeline(status.PipelineId, 0); exists && !strings.EqualFold(pc.Channel.Status, "START") {
		status.Status = "stopped"
		if strings.EqualFold(pc.Channel.Status, "PAUSE") {
			status.Status = "paused"
		}
	}
	if metav1.Time(status.At).IsZero() {
		status.At = metav1.Timestamp(time.Now().UTC())
	}
	return status
}
