// Package row provides structural operations on row column metadata. It does
// not retain row values or mutable worker state.
package row

import "strings"

// ContainsColumn checks column membership using the database's case-insensitive name comparison.
func ContainsColumn(names []string, name string) bool {
	for _, n := range names {
		if strings.EqualFold(n, name) {
			return true
		}
	}
	return false
}

// SameColumnSet checks exact column identity and rejects duplicate names.
func SameColumnSet(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	seen := make(map[string]bool, len(left))
	for _, name := range left {
		if seen[name] {
			return false
		}
		seen[name] = true
	}
	for _, name := range right {
		if !seen[name] {
			return false
		}
		delete(seen, name)
	}
	return len(seen) == 0
}

// RemoveColumn copies metadata while removing exact occurrences of a name.
func RemoveColumn(names []string, name string) []string {
	if names == nil {
		return nil
	}
	out := make([]string, 0, len(names))
	for _, candidate := range names {
		if candidate != name {
			out = append(out, candidate)
		}
	}
	return out
}
