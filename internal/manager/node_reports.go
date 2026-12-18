package manager

import (
	"slices"
	"strings"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/manager/validation"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func (m *Manager) handleWireReport(body []byte) (*runtimev1alpha1.Response, bool) {
	return m.handleNodeReport(body, false)
}

func (m *Manager) handleNodeReport(body []byte, resume bool) (*runtimev1alpha1.Response, bool) {
	e, err := runtimev1alpha1.DecodeEnvelope(body)
	if err != nil {
		return resources.Failure(400, "invalid node message"), false
	}
	if !e.Verify(m.state.NodeSecrets[e.NodeId]) {
		return resources.Failure(403, "node authentication failed"), false
	}
	index := -1
	for i, n := range m.state.Snapshot.Nodes {
		if n.Id == e.NodeId && (resume || n.Enabled || e.Kind == runtimev1alpha1.KindConfigAck || e.Kind == runtimev1alpha1.KindCommandAck) {
			index = i
		}
	}
	if index < 0 {
		return resources.Failure(403, "node is not enabled"), false
	}
	now := time.Now().UTC()
	s := m.state.Snapshot
	switch e.Kind {
	case runtimev1alpha1.KindHello, runtimev1alpha1.KindHeartbeat:
		var h = &runtimev1alpha1.Hello{}
		if e.DecodePayload(h) != nil {
			return resources.Failure(400, "invalid heartbeat"), false
		}
		if err := validation.NodeSystemInfo(h.System); err != nil {
			return resources.Failure(400, "invalid node system information"), false
		}
		// An authenticated offline prefix must drain before the empty config
		// ACK behind it. Historical liveness cannot re-enable a disabled Node.
		if !s.Nodes[index].Enabled {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		if h.System != nil {
			info := iproto.CloneMessage(h.System)
			s.Nodes[index].System = info
		}
		// A node that starts says hello, and one that was away is back with its next
		// heartbeat: either way, what could not be published to it can be again.
		returned := e.Kind == runtimev1alpha1.KindHello || s.Nodes[index].Status != "ONLINE"
		s.Nodes[index].Status = "ONLINE"
		s.Nodes[index].LastSeen = metav1.Timestamp(now)
		if h.Revision > s.Revision {
			return resources.Failure(409, "node configuration is newer than manager"), false
		}
		legacyStarted := h.System != nil && !supportsPipelineConfiguration(s.Nodes[index]) &&
			m.retireLegacyNodeObservations(s.Nodes[index], h.Revision, metav1.Time(e.At))
		if returned {
			m.releasePublicationRetries(e.NodeId)
		}
		if h.Revision != s.Revision || e.Kind == runtimev1alpha1.KindHello || legacyStarted {
			if err := m.queueNodeConfiguration(s.Nodes[index]); err != nil {
				return resources.Failure(500, "configuration encoding failed"), false
			}
		}
	case runtimev1alpha1.KindConfigAck:
		var ack = &runtimev1alpha1.Ack{}
		if e.DecodePayload(ack) != nil {
			return resources.Failure(400, "invalid config acknowledgment"), false
		}
		if ack.PipelineConfiguration != nil {
			return m.recordPipelineConfiguration(e, ack, s.Nodes[index])
		}
		if e.PipelineId != "" {
			return resources.Failure(400, "invalid node configuration acknowledgment"), false
		}
		if !ack.Success {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		if ack.Revision > s.Revision {
			return resources.Failure(409, "configuration acknowledgment exceeds manager revision"), false
		}
		if ack.Revision > s.Nodes[index].ConfigRevision {
			s.Nodes[index].ConfigRevision = ack.Revision
		}
		m.state.Outbox = slices.DeleteFunc(m.state.Outbox, func(p statemodel.OutboundMessage) bool {
			return p.NodeID == e.NodeId && p.Kind == runtimev1alpha1.KindConfig && p.Revision <= ack.Revision
		})
	case runtimev1alpha1.KindCommandAck:
		var ack = &runtimev1alpha1.Ack{}
		if e.DecodePayload(ack) != nil {
			return resources.Failure(400, "invalid command acknowledgment"), false
		}
		// The answer of a node to a stage of a consistency check goes to the cycle that waits for it, before the
		// commands that are kept, which it is not one of.
		if handled, changed := m.routeVerifyAck(e, ack, now); handled {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), changed
		}
		if resume && !slices.ContainsFunc(s.Commands, func(command *runtimev1alpha1.Command) bool { return command.Id == ack.Id && command.NodeId == e.NodeId }) {
			return m.handleHistoricalCommandAck(e, ack)
		}
		return m.handleCommandAcknowledgment(e, ack, now)
	case runtimev1alpha1.KindStatus:
		var v = &telemetryv1alpha1.NodeStatus{}
		if e.DecodePayload(v) != nil || v.NodeId != e.NodeId {
			return resources.Failure(400, "invalid pipeline status ownership"), false
		}
		pipelineIndex := slices.IndexFunc(s.Pipelines, func(pipeline *corev1alpha1.Pipeline) bool { return pipeline.Id == v.PipelineId })
		if pipelineIndex < 0 || !validation.NodeOwnsPipelineStage(s.Pipelines[pipelineIndex], e.NodeId, v.Stage) {
			if inForce := m.configurationAt(v.PipelineId, e.Revision); inForce != nil && validation.NodeOwnsPipelineStage(iproto.CloneMessage(inForce.Config.Pipeline), e.NodeId, v.Stage) {
				return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
			}
			return resources.Failure(400, "invalid pipeline status ownership"), false
		}
		if !slices.Contains([]string{"SELECT", "EXTRACT", "TRANSFORM", "LOAD", "PIPELINE"}, v.Stage) || !slices.Contains([]string{"RUNNING", "STOPPED", "PAUSED", "ERROR", "STARTING", "IDLE"}, v.Status) {
			return resources.Failure(400, "invalid pipeline status"), false
		}
		v.ConfigRevision, v.AppliedConfigRevision, v.DesiredConfigRevision, v.BlockingBatchId = 0, 0, 0, ""
		for _, pipeline := range s.Pipelines {
			if pipeline.Id != v.PipelineId {
				continue
			}
			if v.Epoch < pipeline.Parameters.PositionEpoch {
				return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
			}
			if v.Epoch > pipeline.Parameters.PositionEpoch {
				return resources.Failure(409, "pipeline status position epoch is unknown"), false
			}
		}
		if len(v.Leadership) > 128 {
			return resources.Failure(400, "invalid selector leadership identity"), false
		}
		for _, previous := range s.Statuses {
			if previous.NodeId == v.NodeId && previous.PipelineId == v.PipelineId && previous.Stage == v.Stage && (previous.Epoch > v.Epoch || previous.Epoch == v.Epoch && previous.Generation > v.Generation) {
				return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
			}
		}
		if m.hasProcessedReport(e.Id) {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		// Signed origin time orders observations from the same node and
		// generation, including a prefix resumed after a long disconnection.
		origin := metav1.Time(v.At)
		if origin.IsZero() {
			origin = metav1.Time(e.At)
		}
		if origin.Year() < 1000 || origin.Year() > 9999 {
			return resources.Failure(400, "invalid status timestamp"), false
		}
		key := v.NodeId + "/" + v.PipelineId + "/" + v.Stage
		previous := m.state.StatusOrder[key]
		if previous.Epoch == v.Epoch && previous.Generation == v.Generation && !previous.Origin.IsZero() && origin.Before(previous.Origin) {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		if m.state.StatusOrder == nil {
			m.state.StatusOrder = make(map[string]statemodel.StatusReportOrder)
		}
		m.state.StatusOrder[key] = statemodel.StatusReportOrder{Epoch: v.Epoch, Generation: v.Generation, Origin: origin}
		v.At = metav1.Timestamp(now)
		if resume {
			v.At = metav1.Timestamp(origin)
		}
		v.Message = truncateReportMessage(v.Message)
		// When the position last moved is for the Manager to say, from the status that it holds: what a
		// node puts there is not believed. A position that has not changed keeps its time; one that has,
		// or one that was not reported before, has the time of this report, which is not in the future.
		v.PositionAt = nil
		if v.Position != nil {
			movedAt := metav1.Time(v.At)
			if movedAt.After(now) {
				movedAt = now
			}
			v.PositionAt = metav1.Timestamp(movedAt)
		}
		var previousStatus *telemetryv1alpha1.NodeStatus
		for i := range s.Statuses {
			if s.Statuses[i].NodeId == v.NodeId && s.Statuses[i].PipelineId == v.PipelineId && s.Statuses[i].Stage == v.Stage {
				previousStatus = s.Statuses[i]
			}
		}
		if previousStatus != nil && v.Position != nil && previousStatus.PositionAt != nil && samePosition(previousStatus.Position, v.Position) {
			v.PositionAt = previousStatus.PositionAt
		}
		if v.Status == "ERROR" && v.Message != "" {
			m.observeError(v.PipelineId, v.NodeId, v.Message, metav1.Time(v.At), now)
		}
		replaced := false
		for i := range s.Statuses {
			if s.Statuses[i].NodeId == v.NodeId && s.Statuses[i].PipelineId == v.PipelineId && s.Statuses[i].Stage == v.Stage {
				s.Statuses[i] = iproto.CloneMessage(v)
				replaced = true
			}
		}
		if !replaced {
			overLimit := len(m.state.StatusOrder) > liveTelemetryLimit
			if overLimit {
				oldest := slices.IndexFunc(s.Statuses, func(status *telemetryv1alpha1.NodeStatus) bool { return status.Stage != configurationStage })
				if oldest >= 0 {
					s.Statuses = slices.Delete(s.Statuses, oldest, oldest+1)
				}
			}
			s.Statuses = append(s.Statuses, v)
			if overLimit {
				retained := make(map[string]statemodel.StatusReportOrder, liveTelemetryLimit)
				for _, status := range s.Statuses {
					if status.Stage == configurationStage {
						continue
					}
					key := status.NodeId + "/" + status.PipelineId + "/" + status.Stage
					retained[key] = m.state.StatusOrder[key]
				}
				m.state.StatusOrder = retained
			}
		}
		m.recordProcessedReport(e.Id)
		if v.Stage == "SELECT" && v.Status == "RUNNING" && v.Generation > 0 && v.Leadership != "" && validBinlogPosition(v.Position) {
			if err := m.markCheckpointInitialized(v.PipelineId); err != nil {
				return resources.Failure(500, "checkpoint initialization could not be queued"), false
			}
		}
	case runtimev1alpha1.KindMetrics:
		var v = &telemetryv1alpha1.Metric{}
		if e.DecodePayload(v) != nil || v.NodeId != e.NodeId || !m.ownsMetricStage(v, e.Revision) || validation.MetricReport(v) != nil {
			return resources.Failure(400, "invalid pipeline metric"), false
		}
		at, valid := reportEventTime(v.At, e.At, now, resume)
		if !valid {
			return resources.Failure(400, "invalid metric timestamp"), false
		}
		v.At = metav1.Timestamp(at)
		inForce := m.configurationAt(v.PipelineId, e.Revision)
		for _, table := range v.Tables {
			found := false
			if inForce != nil {
				for _, pair := range inForce.Config.Pairs {
					if pair.GetPair().GetId() == table.PairId {
						found = true
					}
				}
			}
			if !found {
				return resources.Failure(400, "table metric mapping does not belong to pipeline"), false
			}
		}
		// Report IDs are persisted in records through their timestamp and envelope ID dedup ledger.
		if m.hasProcessedReport(e.Id) {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		previous := iproto.CloneMessage(m.state.MetricTotals[statemodel.MetricStreamKey(v)])
		if accepted, err := m.accumulateMetric(v); err != nil {
			return resources.Failure(400, "invalid cumulative metric counters"), false
		} else if !accepted && !resume {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		// Runtime outbox handoff may be reordered after restart. Resumable
		// reports retain each original delta/time even below the totals high-water
		// mark; the durable report stream prevents replaying the same sample.
		if !resume {
			v.SetCounters(&telemetryv1alpha1.MetricCounters{
				Selected: v.Cumulative.Selected - previous.Selected, Extracted: v.Cumulative.Extracted - previous.Extracted,
				Transformed: v.Cumulative.Transformed - previous.Transformed, Loaded: v.Cumulative.Loaded - previous.Loaded,
				Failed: v.Cumulative.Failed - previous.Failed, Skipped: v.Cumulative.Skipped - previous.Skipped, Bytes: v.Cumulative.Bytes - previous.Bytes,
			})
		}
		s.Metrics = boundedAppend(s.Metrics, v, liveTelemetryLimit)
		m.observeMetric(v.PipelineId, at, now)
		m.recordProcessedReport(e.Id)
	case runtimev1alpha1.KindLog:
		var v = &telemetryv1alpha1.LogRecord{}
		if e.DecodePayload(v) != nil || v.NodeId != e.NodeId || (v.PipelineId != "" && !m.ownsReportPipeline(e.NodeId, v.PipelineId, e.Revision)) {
			return resources.Failure(400, "invalid node log ownership"), false
		}
		if !slices.Contains([]string{"DEBUG", "INFO", "WARN", "ERROR"}, v.Level) {
			return resources.Failure(400, "invalid log level"), false
		}
		if m.hasProcessedReport(e.Id) {
			return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), false
		}
		v.Id = e.Id
		at, valid := reportEventTime(v.At, e.At, now, resume)
		if !valid {
			return resources.Failure(400, "invalid log timestamp"), false
		}
		v.At = metav1.Timestamp(at)
		v.Message = truncateReportMessage(v.Message)
		for key := range v.Fields {
			lower := strings.ToLower(key)
			if strings.Contains(lower, "password") || strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "credential") {
				delete(v.Fields, key)
			}
		}
		s.Logs = boundedAppend(s.Logs, v, liveTelemetryLimit)
		if v.Level == "ERROR" && v.PipelineId != "" {
			m.observeError(v.PipelineId, v.NodeId, reportedError(v), metav1.Time(v.At), now)
		}
		m.recordProcessedReport(e.Id)
	default:
		return resources.Failure(400, "unsupported node message kind"), false
	}
	return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), true
}

func (m *Manager) hasProcessedReport(id string) bool { return slices.Contains(m.state.ReportIDs, id) }
func (m *Manager) recordProcessedReport(id string) {
	m.state.ReportIDs = boundedAppend(m.state.ReportIDs, id, 4096)
}

// samePosition reports whether two reports say that a stage is at the same place. A report with no
// position says nothing of one, and so is the same as no other.
func samePosition(a, b *corev1alpha1.Position) bool {
	return a != nil && b != nil && a.GetFile() == b.GetFile() && a.GetOffset() == b.GetOffset() && a.GetGtid() == b.GetGtid()
}

func truncateReportMessage(v string) string {
	if len(v) > 4096 {
		return v[:4096]
	}
	return v
}
