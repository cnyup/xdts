package transport

import (
	"errors"
	"fmt"
	"time"
)

// MaxMessageSize bounds an inline P2P envelope. The SQLValue and execution
// journals still hold complete batches; streaming reception alone cannot make an
// unbounded SQL row safe to decode or replay.
const MaxMessageSize = 64 << 20

// MinTransferRate is the slowest sustained throughput, in bytes per second, at
// which a publication is still expected to complete. A link below it cannot move a
// MaxMessageSize message in the time PublishBudget grants and counts as stalled.
const MinTransferRate = 1 << 20

// ErrMessageTooLarge identifies a publication rejected before network I/O.
var ErrMessageTooLarge = errors.New("message exceeds inline transport limit")

// MessageSizeError reports bounds without including any message content.
type MessageSizeError struct {
	Size  int
	Limit int
}

// Error reports the encoded size and the requirement for a large-object path.
func (e *MessageSizeError) Error() string {
	return fmt.Sprintf("message size %d bytes exceeds inline transport limit %d bytes; large values require a streaming payload path", e.Size, e.Limit)
}

// Unwrap makes size rejections recognizable across wrapped pipeline failures.
func (e *MessageSizeError) Unwrap() error { return ErrMessageTooLarge }

// ValidateMessageSize rejects oversized messages before copying or publishing.
func ValidateMessageSize(size int) error {
	if size > MaxMessageSize {
		return &MessageSizeError{Size: size, Limit: MaxMessageSize}
	}
	return nil
}

// PublishBudget adds transfer time at MinTransferRate to the setup and receipt budget. Clamp
// the size to the supported message range.
func PublishBudget(base time.Duration, size int) time.Duration {
	size = min(max(size, 0), MaxMessageSize)
	return base + time.Duration(size)*time.Second/MinTransferRate
}
