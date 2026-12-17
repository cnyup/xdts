package server

import (
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"time"
)

const (
	// maxLoginUsername is the longest username the Manager stores, so a longer one
	// can match no account.
	maxLoginUsername = 128

	// A key that keeps failing is blocked for loginBackoffBase after its free
	// failures are used up, and for twice as long after every further failure, up
	// to loginBackoffMax. Failures are forgotten after loginFailureWindow without
	// one; that is longer than the longest block, so the backoff cannot be reset by
	// waiting out a single block.
	accountFreeFailures = 5
	clientFreeFailures  = 20
	loginBackoffBase    = 10 * time.Second
	loginBackoffMax     = 15 * time.Minute
	loginFailureWindow  = time.Hour

	// loginSlots bounds the login requests being handled at once. Each one hashes a
	// password inside the Manager's single state owner, so a small number is
	// enough for people and keeps a flood from filling the owner's queue.
	loginSlots = 4

	// maxTrackedLogins bounds the memory of each table of failure records.
	maxTrackedLogins = 10000
)

// loginOutcome tells the guard how an admitted attempt ended.
type loginOutcome int

const (
	// loginInconclusive covers every end that says nothing about the credentials,
	// such as an unavailable Manager.
	loginInconclusive loginOutcome = iota
	// loginAccepted is a login that created a session.
	loginAccepted
	// loginRefused is a login with credentials the Manager rejected.
	loginRefused
)

type loginRecord struct {
	failures     int
	lastFailure  time.Time
	blockedUntil time.Time
}

// loginGuard slows down password guessing before a login reaches the Manager.
// It tracks failed logins per client address and per username, so one source
// cannot try many accounts and many sources cannot all try one account, and it
// keeps blocked attempts away from the Manager entirely. Its state is private to
// this process: with several Manager instances each keeps its own count.
type loginGuard struct {
	lock     sync.Mutex
	now      func() time.Time
	clients  map[string]*loginRecord
	accounts map[string]*loginRecord
	slots    chan struct{}
}

// admit decides whether a login attempt may reach the Manager. When it may, the
// returned function must be called exactly once with the outcome, which also
// frees the attempt's slot. When it may not, retryAfter says how long to wait.
// A refusal gives no hint whether the username exists.
func (g *loginGuard) admit(client, username string) (done func(loginOutcome), retryAfter time.Duration, admitted bool) {
	now := g.now()
	g.lock.Lock()
	defer g.lock.Unlock()
	if wait := max(blockedFor(g.clients, client, now), blockedFor(g.accounts, username, now)); wait > 0 {
		return nil, wait, false
	}
	select {
	case g.slots <- struct{}{}:
	default:
		return nil, time.Second, false
	}
	// A second call would wait for a slot nobody holds while holding the lock.
	var once sync.Once
	return func(outcome loginOutcome) { once.Do(func() { g.finish(client, username, outcome) }) }, 0, true
}

func (g *loginGuard) finish(client, username string, outcome loginOutcome) {
	now := g.now()
	var blocks []loginBlock
	g.lock.Lock()
	<-g.slots
	switch outcome {
	case loginAccepted:
		// Only the account is forgiven. A client that owns an account could
		// otherwise clear its own failures with a login in between guesses.
		delete(g.accounts, username)
	case loginRefused:
		if wait := g.fail(g.clients, client, clientFreeFailures, now); wait > 0 {
			blocks = append(blocks, loginBlock{scope: "client", wait: wait})
		}
		if len(username) <= maxLoginUsername {
			if wait := g.fail(g.accounts, username, accountFreeFailures, now); wait > 0 {
				blocks = append(blocks, loginBlock{scope: "account", wait: wait})
			}
		}
	}
	g.lock.Unlock()
	// The attempted username is not logged: people type their password into that
	// field often enough.
	for _, block := range blocks {
		slog.Warn("login attempts blocked", slog.String("scope", block.scope), slog.String("client", client), slog.Duration("retry_after", block.wait))
	}
}

type loginBlock struct {
	scope string
	wait  time.Duration
}

// fail records one failed login under key and returns how long the key is now
// blocked, or zero when it still has free failures.
func (g *loginGuard) fail(records map[string]*loginRecord, key string, free int, now time.Time) time.Duration {
	record := records[key]
	if record == nil {
		g.makeRoom(records, now)
		record = &loginRecord{}
		records[key] = record
	}
	if now.Sub(record.lastFailure) > loginFailureWindow {
		record.failures = 0
	}
	record.failures++
	record.lastFailure = now
	if record.failures < free {
		return 0
	}
	wait := loginBackoffBase
	for excess := record.failures - free; excess > 0 && wait < loginBackoffMax; excess-- {
		wait *= 2
	}
	wait = min(wait, loginBackoffMax)
	record.blockedUntil = now.Add(wait)
	return wait
}

// makeRoom keeps a table below maxTrackedLogins by dropping records that have
// expired and, if that is not enough, the one whose last failure is the oldest.
func (g *loginGuard) makeRoom(records map[string]*loginRecord, now time.Time) {
	if len(records) < maxTrackedLogins {
		return
	}
	var oldestKey string
	var oldest time.Time
	for key, record := range records {
		if !record.blockedUntil.After(now) && now.Sub(record.lastFailure) > loginFailureWindow {
			delete(records, key)
		} else if oldest.IsZero() || record.lastFailure.Before(oldest) {
			oldestKey, oldest = key, record.lastFailure
		}
	}
	if len(records) >= maxTrackedLogins {
		delete(records, oldestKey)
	}
}

// clientKey names the source of a request by its address. An IPv6 client gets
// the whole /64 its address belongs to, since a single subscriber usually holds
// one and could otherwise change address at will. Forwarding headers are not
// consulted: without a list of trusted proxies any client could forge them, so
// behind a proxy all clients share the proxy's address.
func clientKey(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	addr = addr.Unmap().WithZone("")
	if addr.Is6() {
		if prefix, err := addr.Prefix(64); err == nil {
			return prefix.String()
		}
	}
	return addr.String()
}

func newLoginGuard(now func() time.Time) *loginGuard {
	return &loginGuard{
		now:      now,
		clients:  make(map[string]*loginRecord),
		accounts: make(map[string]*loginRecord),
		slots:    make(chan struct{}, loginSlots),
	}
}

func blockedFor(records map[string]*loginRecord, key string, now time.Time) time.Duration {
	if record, ok := records[key]; ok && record.blockedUntil.After(now) {
		return record.blockedUntil.Sub(now)
	}
	return 0
}
