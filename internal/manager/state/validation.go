package state

import (
	"fmt"
	"strings"
	"uuid"
)

// ValidUUID accepts a canonical, nonzero UUID used by durable claims and stream epochs.
func ValidUUID(id string) bool {
	value, err := uuid.Parse(id)
	return err == nil && value != (uuid.UUID{}) && value.String() == id
}

// MaxNameBytes is the width of the columns that the name of a resource is kept in, and the key that
// keeps it unique is made from the name in lower case.
const MaxNameBytes = 512

// ValidateUniqueNames rejects blank or repeated case-insensitive resource names, and names that are
// too long for the columns that keep them: the repository would refuse them, or in a database that
// cuts a value short would keep a name that is not the one that was written.
func ValidateUniqueNames[T any](values []T, name func(T) string, kind string) error {
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		text := name(value)
		key := strings.ToLower(strings.TrimSpace(text))
		if key == "" {
			return fmt.Errorf("%s name must be nonblank and unique", kind)
		}
		// Lower case is not always as long as the name: the key can be longer than the name it comes from.
		if len(text) > MaxNameBytes || len(key) > MaxNameBytes {
			return fmt.Errorf("%s name must not exceed %d bytes", kind, MaxNameBytes)
		}
		if seen[key] {
			return fmt.Errorf("%s name must be nonblank and unique", kind)
		}
		seen[key] = true
	}
	return nil
}
