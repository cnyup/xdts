package engine

import "xdts.io/mysql/internal/transport"

// inlineBatchTarget is a soft JSON size target for aggregating source rows.
// Individual transactions and rows remain indivisible; the publication encoder
// enforces the hard signed-message bound before admitting them to the outbox.
const inlineBatchTarget = 1 << 20

// validateInlineSourceValues bounds extra copies made after the database driver
// has materialized a row. This cannot bound the driver's own read allocation.
func validateInlineSourceValues(values []any) error {
	for _, value := range values {
		size := 0
		switch value := value.(type) {
		case []byte:
			size = len(value)
		case string:
			size = len(value)
		}
		if err := transport.ValidateMessageSize(size); err != nil {
			return permanentFailure(err)
		}
	}
	return nil
}
