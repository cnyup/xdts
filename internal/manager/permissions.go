package manager

import (
	"net/http"
	"slices"
	"strings"

	"xdts.io/mysql/internal/manager/resources"
	core "xdts.io/mysql/proto/core/v1alpha1"
	runtimepb "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func customRole(s *runtimepb.Snapshot, id string) *core.AccessRole {
	for _, r := range s.Roles {
		if r.Id == id {
			return r
		}
	}
	return nil
}

func allowed(s *runtimepb.Snapshot, role string, req *runtimepb.Request) bool {
	if role == "ADMIN" {
		return true
	}
	switch req.Resource {
	case "snapshot":
		return req.Method == http.MethodGet
	case "roles", "users", "transport", "nodes/deployment", "nodes/force-delete", "nodes/reset-credentials":
		return false
	}
	_, history := historyQueryKind(req.Resource)
	write := req.Method != http.MethodGet && !history
	if role == "VIEWER" {
		return !write
	}
	if role == "OPERATOR" {
		return !write || (req.Resource != "nodes" && req.Resource != "notification-receivers")
	}
	grants := customRole(s, role).GetPermissions()
	resource := strings.TrimSuffix(req.Resource, "/query")
	switch resource {
	case "channels/state":
		resource = "channels"
	case "consistency-checks/run", "consistency-checks/repair", "consistency-results", "consistency-states":
		resource = "consistency_checks"
	case "metric-totals":
		resource = "metrics"
	case "statuses":
		resource = "positions"
	case "commands":
		// Read only the requested preview if the operator can initiate that exact
		// pipeline inspection but cannot browse the command history.
		if req.Method == http.MethodGet && req.Id != "" && grants["commands"] == "" {
			for _, cmd := range s.Commands {
				if cmd.Id == req.Id && runtimepb.PipelineInspection(cmd.Action) {
					return grants[inspectionFeature(cmd.Action)] == "write"
				}
			}
			return false
		}
	case "nodes/commands":
		var cmd runtimepb.Command
		if resources.DecodeStrict(req.Body, &cmd) != nil {
			return false
		}
		switch cmd.Action {
		case "read-position", "key-columns", "key-tables":
			resource = inspectionFeature(cmd.Action)
		case "test-source", "list-databases", "list-tables", "list-columns":
			resource = "sources"
		case "full-sync", "cancel-full-sync":
			resource = "fullsync"
			if isFullSyncAction(cmd.Action) && cmd.FullSyncCompletion == runtimepb.FullSyncStartIncremental && grants["channels"] != "write" {
				return false
			}
		case "delete-position", "reset-position":
			resource = "positions"
		case "sync-keys", "delete-keys":
			resource = "consistency_checks"
		case "restart":
			resource = "commands"
		default:
			return false
		}
	}
	level := grants[strings.ReplaceAll(resource, "-", "_")]
	return level == "write" || (!write && level == "read")
}

func inspectionFeature(action string) string {
	if action == "read-position" {
		return "positions"
	}
	return "consistency_checks"
}

// Restrict a detached public copy before caching, including for SSE and metrics.
func restrictSnapshot(v *runtimepb.Snapshot, role string) {
	if role == "ADMIN" {
		return
	}
	v.Users = nil
	r := customRole(v, role)
	v.Roles = nil
	if role == "VIEWER" || role == "OPERATOR" {
		return
	}
	if r != nil {
		v.Roles = []*core.AccessRole{r}
	}
	msg := v.ProtoReflect()
	fields := msg.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		if f.Name() == "revision" || f.Name() == "roles" {
			continue
		}
		if f.Name() == "statuses" && r.GetPermissions()["positions"] == "" && r.GetPermissions()["pipelines"] != "" {
			v.Statuses = slices.DeleteFunc(v.Statuses, func(status *telemetryv1alpha1.NodeStatus) bool {
				return status.Stage != configurationStage
			})
			continue
		}
		if !allowed(v, role, &runtimepb.Request{Resource: strings.ReplaceAll(string(f.Name()), "_", "-"), Method: http.MethodGet}) {
			msg.Clear(f)
		}
	}
}
