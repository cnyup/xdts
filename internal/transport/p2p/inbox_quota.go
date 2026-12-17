package p2p

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
	"sync"

	"gorm.io/gorm"

	"xdts.io/mysql/internal/transport"
)

const (
	dataQuota    int64 = 256 << 20
	controlQuota int64 = 64 << 20
	// A stalled pipeline can occupy at most half the shared data budget.
	dataQueueQuota = dataQuota / 2
)

// inboxQuota is the bytes that deliveries in flight have reserved in an inbox, by queue. A
// delivery reserves its room before its body is read, and gives it back when it is over: by
// then its row is stored, which the inbox counts itself.
type inboxQuota struct {
	lock     sync.Mutex
	reserved map[string]int64
}

// fits reports whether size more bytes of queue fit the inbox, with the bytes that are stored
// and, for a delivery that has not stored its own yet, those that other deliveries have
// reserved of the queue and of its kind. It is the one place that knows the limits.
func (i *inbox) fits(tx *gorm.DB, queue string, size, reservedInQueue, reservedInKind int64) (bool, error) {
	kind := tx.Model(&inboxRow{})
	limit := dataQuota
	control := isControlQueue(queue)
	if control {
		limit = controlQuota
		kind = kind.Where("queue LIKE ?", "node.%")
	} else {
		kind = kind.Where("queue NOT LIKE ?", "node.%")
	}
	var stored int64
	if err := kind.Select("COALESCE(SUM(size), 0)").Scan(&stored).Error; err != nil {
		return false, err
	}
	if stored+reservedInKind+size > limit {
		return false, nil
	}
	if control {
		return true, nil
	}
	var inQueue int64
	if err := tx.Model(&inboxRow{}).Where("queue = ?", queue).Select("COALESCE(SUM(size), 0)").Scan(&inQueue).Error; err != nil {
		return false, err
	}
	return inQueue+reservedInQueue+size <= dataQueueQuota, nil
}

// reserve claims room for a delivery of size bytes of queue before its body is read, so that
// deliveries that arrive together cannot all write their bodies and find out afterwards that
// there was room for some. It returns transport.ErrNack when the queue or its kind has no room
// left, counting what is stored and what the deliveries in flight have reserved. The
// reservation lasts until the function it returns is called.
func (i *inbox) reserve(ctx context.Context, queue string, size int64) (func(), error) {
	i.quota.lock.Lock()
	defer i.quota.lock.Unlock()
	var inKind int64
	for name, reserved := range i.quota.reserved {
		if isControlQueue(name) == isControlQueue(queue) {
			inKind += reserved
		}
	}
	var fit bool
	err := i.db.WithORM(ctx, func(tx *gorm.DB) error {
		var err error
		fit, err = i.fits(tx, queue, size, i.quota.reserved[queue], inKind)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !fit {
		return nil, transport.ErrNack
	}
	if i.quota.reserved == nil {
		i.quota.reserved = make(map[string]int64)
	}
	i.quota.reserved[queue] += size
	return sync.OnceFunc(func() {
		i.quota.lock.Lock()
		defer i.quota.lock.Unlock()
		if i.quota.reserved[queue] -= size; i.quota.reserved[queue] <= 0 {
			delete(i.quota.reserved, queue)
		}
	}), nil
}

// known reports whether the inbox has the message, or has processed it.
func (i *inbox) known(ctx context.Context, id string) (bool, error) {
	var count int64
	err := i.db.WithORM(ctx, func(tx *gorm.DB) error {
		if err := tx.Model(&inboxReceiptRow{}).Where("id = ?", id).Count(&count).Error; err != nil || count > 0 {
			return err
		}
		return tx.Model(&inboxRow{}).Where("id = ?", id).Count(&count).Error
	})
	return count > 0, err
}

// skip reads a body that is kept nowhere, and checks it as putReader checks one it keeps. The
// sender has sent it all and is owed an answer; reading it takes the time that it takes the
// sender and no room.
func skip(ctx context.Context, reader io.Reader, size int64, expected string) error {
	hash := sha256.New()
	count, err := io.CopyBuffer(hash, io.LimitReader(reader, size+1), make([]byte, 1<<20))
	if err != nil || count != size || hex.EncodeToString(hash.Sum(nil)) != expected || ctx.Err() != nil {
		return errInvalid
	}
	return nil
}

func isControlQueue(queue string) bool { return strings.HasPrefix(queue, "node.") }
