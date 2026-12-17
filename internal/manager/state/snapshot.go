package state

import (
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// NewSnapshot creates independent collections.
func NewSnapshot() *runtimev1alpha1.Snapshot {
	return &runtimev1alpha1.Snapshot{
		NotificationReceivers: []*corev1alpha1.NotificationReceiver{}, Scripts: []*corev1alpha1.Script{},
		Nodes: []*corev1alpha1.Node{}, Sources: []*corev1alpha1.DataSource{},
		Channels: []*corev1alpha1.Channel{}, Pipelines: []*corev1alpha1.Pipeline{}, Mappings: []*corev1alpha1.Mapping{},
		AlarmRules: []*corev1alpha1.AlarmRule{}, ConsistencyChecks: []*corev1alpha1.ConsistencyCheck{},
		ConsistencyStates: []*telemetryv1alpha1.ConsistencyState{}, ConsistencyResults: []*telemetryv1alpha1.ConsistencyResult{}, Roles: []*corev1alpha1.AccessRole{}, Users: []*corev1alpha1.User{}, Statuses: []*telemetryv1alpha1.NodeStatus{},
		Metrics: []*telemetryv1alpha1.Metric{}, Logs: []*telemetryv1alpha1.LogRecord{}, Alarms: []*telemetryv1alpha1.AlarmEvent{},
		Commands: []*runtimev1alpha1.Command{}, Audit: []*telemetryv1alpha1.AuditRecord{},
	}
}
