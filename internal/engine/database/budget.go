package database

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// A node process may have many workers, each with several private pools.
// Freeze the budget before node bootstrap; changing it requires a restart.
var processBudget = sync.OnceValues(func() (*connectionBudget, error) {
	return parseBudget(os.Getenv("DTS_NODE_SQL_MAX_OPEN"))
})

func parseBudget(raw string) (*connectionBudget, error) {
	if raw == "" {
		return nil, nil
	}
	n, err := strconv.ParseUint(raw, 10, 16)
	if err != nil {
		return nil, errors.New("DTS_NODE_SQL_MAX_OPEN must be an integer between 0 and 65535")
	}
	if n == 0 {
		return nil, nil
	}
	return &connectionBudget{slots: make(chan struct{}, n)}, nil
}

// SQLConnectionLimit validates the node setting before opening any storage.
func SQLConnectionLimit() (int, error) {
	budget, err := processBudget()
	if budget == nil {
		return 0, err
	}
	return cap(budget.slots), nil
}

type connectionBudget struct {
	slots                             chan struct{}
	waiting                           atomic.Int64
	waits, waitNs, timeouts, canceled atomic.Uint64
}

// The MySQL driver's dial context already includes the datasource timeout.
// Idle connections count too: briefly retain hot sessions, then yield capacity
// to other workers before the default dial timeout expires.
const budgetIdleTime = time.Second

func (b *connectionBudget) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if err := b.acquire(ctx); err != nil {
		return nil, err
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, network, address)
	if err != nil {
		<-b.slots
		return nil, err
	}
	// Config always uses TCP. Embed TCPConn so the driver can still perform
	// its syscall.Conn liveness check when reusing an idle connection.
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		conn.Close()
		<-b.slots
		return nil, errors.New("node SQL budget requires TCP")
	}
	return &budgetConn{TCPConn: tcp, budget: b}, nil
}

type budgetConn struct {
	*net.TCPConn
	budget *connectionBudget
	once   sync.Once
	err    error
}

func (c *budgetConn) Close() error {
	c.once.Do(func() {
		c.err = c.TCPConn.Close()
		<-c.budget.slots
	})
	return c.err
}
