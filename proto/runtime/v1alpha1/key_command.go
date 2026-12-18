package v1alpha1

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	metav1 "xdts.io/mysql/proto/meta/v1"
)

// RepairDeleteKeys is the internal command for deleting target-only rows found by a check.
const RepairDeleteKeys = "repair-delete-keys"

// The bounds of what one key command carries. A command is kept in the Manager's state, in its outbox and
// history, and in the state of the node that runs it, so the keys must stay small.
const (
	// MaxCommandKeys is how many keys one command can name.
	MaxCommandKeys = 1000
	// MaxCommandKeyColumns is how many columns the key of a table can have for a key command.
	MaxCommandKeyColumns = 8
	// MaxCommandKeyValue is the longest value of one key column, in bytes.
	MaxCommandKeyValue = 256
	// MaxCommandKeyBytes bounds the column names and all key values of one command together.
	MaxCommandKeyBytes = 32 << 10
)

// ValidateKeyArguments checks what a key command names: a source table, its key columns, and the key of each
// row. It accepts nothing that the action does not use, and it refuses repeated keys, which would be counted twice.
func (x *Command) ValidateKeyArguments() error {
	if x == nil || !KeyAction(x.Action) {
		return errors.New("command does not carry keys")
	}
	if !metav1.ValidIdentifier(x.Schema) || !metav1.ValidIdentifier(x.Table) {
		return errors.New("key command requires a valid schema and table")
	}
	if !x.Position.IsZero() {
		return errors.New("key command does not accept a binlog position")
	}
	columns := x.KeyColumns
	if len(columns) == 0 || len(columns) > MaxCommandKeyColumns {
		return fmt.Errorf("key command requires 1 to %d key columns", MaxCommandKeyColumns)
	}
	size := 0
	seen := make(map[string]bool, len(columns))
	for _, column := range columns {
		folded := strings.ToLower(column)
		if !metav1.ValidIdentifier(column) || seen[folded] {
			return errors.New("key command requires distinct valid key column names")
		}
		seen[folded] = true
		size += len(column)
	}
	if len(x.Keys) == 0 || len(x.Keys) > MaxCommandKeys {
		return fmt.Errorf("key command requires 1 to %d keys", MaxCommandKeys)
	}
	keys := make(map[string]bool, len(x.Keys))
	for index, key := range x.Keys {
		values := key.GetValues()
		if len(values) != len(columns) {
			return fmt.Errorf("key %d has %d values for %d key columns", index+1, len(values), len(columns))
		}
		for _, value := range values {
			if value == "" || len(value) > MaxCommandKeyValue || !utf8.ValidString(value) || strings.ContainsFunc(value, isControl) {
				return fmt.Errorf("key %d has a value that is empty, too long or not printable text", index+1)
			}
			size += len(value)
		}
		// A length prefix keeps the keys ("a,b", "c") and ("a", "b,c") apart.
		var identity strings.Builder
		for _, value := range values {
			fmt.Fprintf(&identity, "%d:%s", len(value), value)
		}
		if keys[identity.String()] {
			return fmt.Errorf("key %d repeats an earlier key", index+1)
		}
		keys[identity.String()] = true
	}
	if size > MaxCommandKeyBytes {
		return fmt.Errorf("keys of a command are limited to %d bytes", MaxCommandKeyBytes)
	}
	return nil
}

func isControl(r rune) bool { return r < 0x20 || r == 0x7f }

// KeyAction reports whether the command copies or deletes rows by their keys.
func KeyAction(action string) bool {
	return action == "sync-keys" || action == "delete-keys" || action == RepairDeleteKeys
}
