package manager

import (
	"bytes"
	"net/http"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"

	"xdts.io/mysql/internal/manager/resources"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

type snapshotView struct {
	role    string
	compact bool
}

// The database version includes status reports and command progress. A
// configuration revision alone would keep showing old observations.
type snapshotCache struct {
	version uint64
	bodies  map[snapshotView][]byte
}

func (m *Manager) snapshotResponse(body []byte, role string) *runtimev1alpha1.Response {
	var options struct {
		Compact bool `json:"compact"`
	}
	if len(body) > 0 && resources.DecodeStrict(body, &options) != nil {
		return resources.Failure(http.StatusBadRequest, "invalid snapshot options")
	}
	key := snapshotView{role: role, compact: options.Compact}
	if m.readingCommitted {
		if cached, ok := m.snapshots.bodies[key]; ok {
			return &runtimev1alpha1.Response{Status: http.StatusOK, Body: bytes.Clone(cached)}
		}
	}
	src := m.state.Snapshot
	if key.compact {
		src = compactSnapshot(src)
	}
	public := src.Public()
	public.Statuses = m.pipelineStatusView()
	restrictSnapshot(public, role)
	response := resources.Success(http.StatusOK, public)
	if m.readingCommitted && response.Status == http.StatusOK {
		// Callers own their response bytes. Never let them modify a cached body.
		m.snapshots.bodies[key] = bytes.Clone(response.Body)
	}
	return response
}

// publicCollection selects a collection before redacting its sensitive fields.
func publicCollection(s *runtimev1alpha1.Snapshot, resource, id string) *runtimev1alpha1.Snapshot {
	src := s.ProtoReflect()
	field := src.Descriptor().Fields().ByName(protoreflect.Name(strings.ReplaceAll(resource, "-", "_")))
	out := new(runtimev1alpha1.Snapshot)
	if field == nil || !src.Has(field) {
		return out
	}
	if id != "" && field.IsList() {
		entries := src.Get(field).List()
		for i := 0; i < entries.Len(); i++ {
			item := entries.Get(i)
			if key, ok := resources.Identity(item.Message().Interface()); ok && key == id {
				out.ProtoReflect().Mutable(field).List().Append(item)
				break
			}
		}
	} else if field.IsList() || field.IsMap() {
		out.ProtoReflect().Set(field, src.Get(field))
	}
	return out.Public()
}

func compactSnapshot(s *runtimev1alpha1.Snapshot) *runtimev1alpha1.Snapshot {
	// Keep active work and alarms in the console view. The history endpoint
	// supplies the metric series, audit events and remaining logs on demand.
	logs := s.Logs
	if len(logs) > 5 {
		logs = slices.Clone(logs)
		slices.SortStableFunc(logs, func(a, b *telemetryv1alpha1.LogRecord) int {
			return metav1.Time(a.GetAt()).Compare(metav1.Time(b.GetAt()))
		})
		logs = logs[len(logs)-5:]
	}
	latest := map[string]*telemetryv1alpha1.Metric{}
	for _, v := range s.Metrics {
		key := v.NodeId + "/" + v.PipelineId + "/" + v.Stage
		if old := latest[key]; old == nil || !metav1.Time(v.At).Before(metav1.Time(old.At)) {
			latest[key] = v
		}
	}
	metrics := make([]*telemetryv1alpha1.Metric, 0, len(latest))
	for _, v := range s.Metrics {
		if latest[v.NodeId+"/"+v.PipelineId+"/"+v.Stage] == v {
			sample := v.DeepCopy()
			sample.Tables = nil
			metrics = append(metrics, sample)
		}
	}
	// Preview data is read once by command ID. Repeating every catalog in the
	// live snapshot would inflate every heartbeat for every console user.
	commands := slices.Clone(s.Commands)
	for i, c := range commands {
		if runtimev1alpha1.PipelineInspection(c.Action) && (c.Metadata != nil || c.Position != nil) {
			commands[i] = &runtimev1alpha1.Command{Id: c.Id, Action: c.Action, NodeId: c.NodeId, PipelineId: c.PipelineId, Schema: c.Schema, Table: c.Table, Status: c.Status, At: c.At, CompletedAt: c.CompletedAt, Message: c.Message}
		}
	}
	return &runtimev1alpha1.Snapshot{
		Metrics: metrics, Revision: s.Revision, Nodes: s.Nodes, Sources: s.Sources, Channels: s.Channels,
		Pipelines: s.Pipelines, Mappings: s.Mappings, AlarmRules: s.AlarmRules,
		Users: s.Users, Roles: s.Roles, Statuses: s.Statuses, Logs: logs, Alarms: s.Alarms, Commands: commands,
		NotificationReceivers: s.NotificationReceivers, Scripts: s.Scripts,
		ConsistencyChecks: s.ConsistencyChecks, ConsistencyStates: s.ConsistencyStates,
		ConsistencyResults: s.ConsistencyResults,
	}
}
