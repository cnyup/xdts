package manager

import (
	"log/slog"
	"slices"
	"strings"
	"time"

	"xdts.io/mysql/internal/manager/alarm"
	statemodel "xdts.io/mysql/internal/manager/state"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

const (
	// alarmEvaluationInterval is how often the rules that look at the state are evaluated.
	alarmEvaluationInterval = alarm.EvaluationInterval
	// alarmErrorWindow is how old an error that a node reports can be to be news. A node that was
	// away reports what it kept when it is back, and an error of an hour ago is not one to wake anyone for.
	alarmErrorWindow = 10 * time.Minute
	// alarmErrorLimit is how much of the text of an error a notification carries. The rules look in all of
	// it, which a report holds to what it may.
	alarmErrorLimit = 300
)

// alarmEngine returns the engine of the rules. It keeps nothing, so it is made where it is used.
func (m *Manager) alarmEngine() *alarm.Engine { return &alarm.Engine{Location: time.Local} }

// evaluateAlarms evaluates the rules that look at the state, once in alarmEvaluationInterval, and
// keeps what they say in the state that the caller commits. It reports whether it changed it. It
// belongs to the owner, like the state.
func (m *Manager) evaluateAlarms(now time.Time) bool {
	if now.Sub(m.alarmsEvaluatedAt) < alarmEvaluationInterval {
		return false
	}
	m.alarmsEvaluatedAt = now
	changed := m.dropStaleNotifications(now)
	changed = m.recordNotices(m.alarmEngine().Evaluate(m.state.Snapshot, now)) || changed
	return m.recoverPipelines(m.recoveries.Evaluate(m.alarmEngine(), m.state.Snapshot, now), now) || changed
}

// observeMetric tells the rules of a pipeline about a metric that one of its nodes reported, and keeps what
// they say in the state that the caller commits. The evaluation that is made every few seconds looks at the
// metrics that the state still holds; a Manager that is busy holds the last seconds only, and a delay or a
// slow batch that was reported between two evaluations would be gone before the second. A report that is
// older than the rules look back is no news, and is not looked at.
func (m *Manager) observeMetric(pipelineID string, at, now time.Time) {
	if len(m.state.Snapshot.AlarmRules) == 0 || now.Sub(at) > alarm.SampleWindow {
		return
	}
	m.recordNotices(m.alarmEngine().EvaluatePipeline(m.state.Snapshot, pipelineID, now))
}

// observeError tells the EXCEPTION rules of a pipeline about an error that one of its nodes reported,
// and keeps what they say in the state that the caller commits. The rules look for their words in the
// text of the error and in nothing that is added to it for the notification: the name of the node is
// not part of what went wrong.
func (m *Manager) observeError(pipelineID, nodeID, text string, at, now time.Time) {
	snapshot := m.state.Snapshot
	if len(snapshot.AlarmRules) == 0 || now.Sub(at) > alarmErrorWindow {
		return
	}
	engine := m.alarmEngine()
	notices := engine.Exception(snapshot, pipelineID, text, now)
	restarts := m.recoveries.Exception(engine, snapshot, pipelineID, text, now)
	if len(notices) == 0 && len(restarts) == 0 {
		return
	}
	name := nodeID
	for _, node := range snapshot.Nodes {
		if node.Id == nodeID {
			name = node.Name
		}
	}
	for _, notice := range notices {
		notice.Text = "节点 " + name + " 报告错误：" + alarm.Truncate(notice.Text, alarmErrorLimit)
	}
	for _, restart := range restarts {
		restart.Text = "节点 " + name + " 报告错误：" + alarm.Truncate(restart.Text, alarmErrorLimit)
	}
	m.recordNotices(notices)
	m.recoverPipelines(restarts, now)
}

// recordNotices keeps the notices as events, and queues a notification of each for the receivers of its
// rule, in the same state. It reports whether there was anything to keep.
func (m *Manager) recordNotices(notices []*alarm.Notice) bool {
	snapshot := m.state.Snapshot
	for _, notice := range notices {
		event := &telemetryv1alpha1.AlarmEvent{
			Id: metav1.NewID(), RuleId: notice.Rule.Id, PipelineId: notice.Pipeline.Id, Message: alarm.Truncate(notice.Text, alarm.MaxMessageRunes),
			Value: notice.Value, Recovered: notice.Recovered, At: metav1.Timestamp(notice.At),
		}
		snapshot.Alarms = alarm.Retain(append(snapshot.Alarms, event), snapshot.AlarmRules, liveTelemetryLimit)
		receivers := alarm.Resolve(notice.Rule.Receiver, snapshot.NotificationReceivers)
		for _, receiver := range receivers {
			m.state.NotificationOutbox = append(m.state.NotificationOutbox, notification(notice, event, receiver))
		}
		slog.Info("alarm recorded", slog.String("rule_id", notice.Rule.Id), slog.String("pipeline_id", notice.Pipeline.Id), slog.Bool("recovered", notice.Recovered), slog.Int("receivers", len(receivers)))
	}
	if over := len(m.state.NotificationOutbox) - alarmNotificationLimit; over > 0 {
		slog.Warn("alarm notification outbox is full", slog.Int("dropped", over))
		m.state.NotificationOutbox = slices.Clone(m.state.NotificationOutbox[over:])
	}
	return len(notices) > 0
}

// notification makes the notification of an event for a receiver. It holds a copy of what the
// receiver is now, so that deleting or changing the receiver does not change what is on its way.
func notification(notice *alarm.Notice, event *telemetryv1alpha1.AlarmEvent, receiver *corev1alpha1.NotificationReceiver) statemodel.AlarmNotification {
	id := metav1.NewID()
	return statemodel.AlarmNotification{
		ID: id, Receiver: alarm.Destination(receiver), RetryLimit: alarmNotificationRetryLimit, Status: notificationPending, NextAttemptAt: notice.At,
		Message: &apiv1alpha1.AlarmNotificationSpec{
			Id: id, AlarmID: event.Id, RuleID: notice.Rule.Id, RuleName: notice.Rule.Name, PipelineID: notice.Pipeline.Id, PipelineName: notice.Pipeline.Name,
			Message: event.Message, Value: event.Value, Recovered: event.Recovered, At: event.At,
		},
	}
}

// reportedError is the text of an error that a node logs: its message, and the reason that the node gives
// in a field of the log, as the message of a failure is the same for all of them and what went wrong is in
// the reason. A node says its reason in the field of the failure of its worker, and the field of the
// failure of a database operation; the first one that it has is the one that is read.
func reportedError(record *telemetryv1alpha1.LogRecord) string {
	for _, key := range []string{"reason", "error_reason"} {
		if reason := strings.TrimSpace(truncateReportMessage(record.Fields[key])); reason != "" && reason != record.Message {
			return record.Message + ": " + reason
		}
	}
	return record.Message
}
