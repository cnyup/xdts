package manager

import (
	"context"
	"net/http"
	"sync"
	"time"

	"xdts.io/mysql/internal/manager/resources"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	// historyReadConcurrency is how many history queries run at once. Each takes a connection
	// of the pool that the state transactions share, and the pool has ten: a few queries,
	// however slow, must leave connections for them.
	historyReadConcurrency = 4
	// historyReadBacklog is how many more may wait for their turn. A console that is open in
	// several places asks for a few pages at a time; anything beyond is refused at once.
	historyReadBacklog = 16
)

// pendingRead is a read-only request that was authorized and validated against the state
// of its group, and is answered after it, from the values it was given there.
type pendingRead struct {
	index int
	run   func(context.Context) *runtimev1alpha1.Response
}

// readRunner runs the reads that the owner has deferred, off the owner and outside any state
// transaction. A history query can take as long as its timeout; run by the owner, inside its
// transaction, it would hold the database lock of every instance and every other request
// behind it, so only a few run at once, and each of them has a time limit that covers its wait.
type readRunner struct {
	// running has a place for each query that runs, admitted one for each that runs or waits.
	running  chan struct{}
	admitted chan struct{}
	timeout  time.Duration
	ctx      context.Context
	cancel   context.CancelFunc
	lock     sync.Mutex
	closed   bool
	workers  sync.WaitGroup
}

// start answers on reply, which has room for the answer, once run has finished. It returns
// at once: it refuses the read when too many are running or waiting, or when the runner was
// closed. A closed runner takes no read into the group that close waits for, so the group is
// never added to while it is waited for.
func (r *readRunner) start(caller context.Context, run func(context.Context) *runtimev1alpha1.Response, reply chan<- *runtimev1alpha1.Response) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.closed {
		reply <- resources.Failure(http.StatusServiceUnavailable, "manager is stopped")
		return
	}
	select {
	case r.admitted <- struct{}{}:
	default:
		reply <- resources.Failure(http.StatusTooManyRequests, "too many history queries")
		return
	}
	r.workers.Go(func() {
		defer func() { <-r.admitted }()
		reply <- r.answer(caller, run)
	})
}

// answer waits for a place to run and runs the read. The time limit covers both. A read whose
// time is up, or that finds the runner stopped, when its turn comes is not run: select takes
// either of two cases that are ready, and a place that is handed over together with the end of
// the time is one of them.
func (r *readRunner) answer(caller context.Context, run func(context.Context) *runtimev1alpha1.Response) *runtimev1alpha1.Response {
	if caller == nil {
		caller = context.Background()
	}
	ctx, cancel := context.WithTimeout(caller, r.timeout)
	defer cancel()
	stop := context.AfterFunc(r.ctx, cancel)
	defer stop()
	select {
	case r.running <- struct{}{}:
		defer func() { <-r.running }()
	case <-ctx.Done():
	}
	if ctx.Err() != nil || r.ctx.Err() != nil {
		if r.ctx.Err() != nil {
			return resources.Failure(http.StatusServiceUnavailable, "manager is stopped")
		}
		if caller.Err() != nil {
			return resources.Failure(http.StatusRequestTimeout, "history query canceled")
		}
		return resources.Failure(http.StatusServiceUnavailable, "history queries are busy")
	}
	response := run(ctx)
	if caller.Err() != nil && r.ctx.Err() == nil {
		return resources.Failure(http.StatusRequestTimeout, "history query canceled")
	}
	return response
}

// close stops the reads in flight, waits for them, and refuses the ones that come after.
func (r *readRunner) close() {
	r.lock.Lock()
	r.closed = true
	r.lock.Unlock()
	r.cancel()
	r.workers.Wait()
}

func newReadRunner(concurrency, backlog int, timeout time.Duration) *readRunner {
	ctx, cancel := context.WithCancel(context.Background())
	return &readRunner{running: make(chan struct{}, concurrency), admitted: make(chan struct{}, concurrency+backlog), timeout: timeout, ctx: ctx, cancel: cancel}
}
