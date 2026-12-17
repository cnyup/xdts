package validation

import "slices"

// CommandAction accepts only current manager commands.
func CommandAction(action string) bool {
	return slices.Contains([]string{"read-position", "key-tables", "key-columns", "test-source", "full-sync", "cancel-full-sync", "reset-position", "delete-position", "restart", "list-databases", "list-tables", "list-columns", "sync-keys", "delete-keys"}, action)
}
