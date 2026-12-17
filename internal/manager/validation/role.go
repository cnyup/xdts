package validation

import (
	"errors"
	"strings"

	core "xdts.io/mysql/proto/core/v1alpha1"
)

// AccessRole validates custom role names and permissions. Identity management
// and device enrollment remain restricted to built-in administrators.
func AccessRole(r *core.AccessRole) error {
	reserved := func(s string) bool {
		switch strings.ToUpper(strings.TrimSpace(s)) {
		case "ADMIN", "OPERATOR", "VIEWER", "管理员", "操作员", "只读":
			return true
		}
		return false
	}
	if reserved(r.Id) || reserved(r.Name) || len(r.Description) > 1024 || len(r.Permissions) == 0 {
		return errors.New("role must have a non-reserved name and at least one permission")
	}
	for key, level := range r.Permissions {
		switch key {
		case "metrics", "logs", "audit", "alarms", "nodes":
			if level != "read" {
				return errors.New("read-only permission required")
			}
		case "channels", "pipelines", "sources", "mappings", "scripts", "positions", "commands", "consistency_checks", "alarm_rules", "notification_receivers", "fullsync":
			if level != "read" && level != "write" {
				return errors.New("invalid role permission")
			}
		default:
			return errors.New("unknown role feature")
		}
	}
	// A full copy is a command against a pipeline. Its progress and prerequisites
	// must be visible to the user who is permitted to schedule it.
	if r.Permissions["fullsync"] != "" && (r.Permissions["pipelines"] == "" || r.Permissions["commands"] == "") {
		return errors.New("fullsync requires read access to pipelines and commands")
	}
	return nil
}
