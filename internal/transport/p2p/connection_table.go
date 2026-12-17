package p2p

import (
	"net"
	"sync"
	"time"
)

// Limit handshakes, authenticated sessions and enrollment connections independently.
const (
	maxPendingConnections     = 128
	maxPendingPerHost         = 32
	maxEstablishedConnections = 1024
	maxConnectionsPerPeer     = 128
	maxAnonymousConnections   = 16
	maxAnonymousPerHost       = 2
	maxHandshakeWindow        = 5 * time.Second
	refusalReportInterval     = 10 * time.Second
)

// refusal says why a connection was turned away. The zero value means that it was not.
type refusal struct {
	reason string
	// host and peer name whom the refusal is about, as far as the reason concerns them.
	host, peer string
	// report is whether this refusal is to be logged; the ones that are not are counted
	// in the suppressed of the next that is.
	report     bool
	suppressed int
}

func (r refusal) refused() bool { return r.reason != "" }

type connectionEntry struct {
	id            uint64
	openedAt      time.Time
	tlsGeneration uint64
	host          string
	peer          string
	established   bool
	anonymous     bool
}

// connectionTable tracks independent admission budgets for handshake, authenticated and
// anonymous connections. Its methods are safe for concurrent use.
type connectionTable[K comparable] struct {
	lock        sync.Mutex
	closed      bool
	sequence    uint64
	entries     map[K]*connectionEntry
	pending     int
	established int
	anonymous   int
	hosts       map[string]int
	peers       map[string]int
	// anonymousHosts counts the anonymous connections of each remote host.
	anonymousHosts map[string]int
	lastReport     time.Time
	suppressed     int
	// failures are the windows of the failed handshakes that were reported, by reason. The
	// reasons are of a fixed set of the transport's own, so the table does not grow with what
	// peers send.
	failures map[string]*failureWindow
}

// failureWindow is when a failed handshake of one reason was last reported, and how many of
// them have not been since.
type failureWindow struct {
	last       time.Time
	suppressed int
}

// handshakeReport says whether a failed handshake is to be logged. The ones that are not are
// counted in the suppressed of the next that is, for each reason on its own: a peer that fails
// again and again does not hide the failure of another.
type handshakeReport struct {
	failure    tlsFailure
	host       string
	report     bool
	suppressed int
}

// handshakeFailed accounts for a connection from the host whose TLS handshake failed, and
// says whether it is to be reported.
func (t *connectionTable[K]) handshakeFailed(host string, failure tlsFailure) handshakeReport {
	report, suppressed := t.throttle(failure.reason)
	return handshakeReport{failure: failure, host: host, report: report, suppressed: suppressed}
}

// throttle says whether an event of the kind is to be logged now, and how many of the kind were
// left out since the last that was. Each kind has a window of its own, so that one that happens
// again and again does not hide another. The kinds are of a fixed set of the transport's own, so
// the table does not grow with what peers send.
func (t *connectionTable[K]) throttle(kind string) (report bool, suppressed int) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.failures == nil {
		t.failures = make(map[string]*failureWindow)
	}
	window := t.failures[kind]
	if window == nil {
		window = &failureWindow{}
		t.failures[kind] = window
	}
	if at := time.Now(); window.last.IsZero() || at.Sub(window.last) >= refusalReportInterval {
		report, suppressed = true, window.suppressed
		window.last, window.suppressed = at, 0
	} else {
		window.suppressed++
	}
	return report, suppressed
}

// handshakeWindow is how long a connection has to complete the TLS handshake.
func (c Config) handshakeWindow() time.Duration {
	if c.PublishTimeout > 0 {
		return min(maxHandshakeWindow, c.PublishTimeout)
	}
	return maxHandshakeWindow
}

// admit takes in a connection that was just accepted. It is pending until establish.
func (t *connectionTable[K]) admit(key K, host string) refusal {
	t.lock.Lock()
	defer t.lock.Unlock()
	switch {
	case t.closed:
		return refusal{reason: "listener is closed"}
	case t.pending >= maxPendingConnections:
		return t.refuse(refusal{reason: "too many connections waiting for the tls handshake", host: host})
	case t.hosts[host] >= maxPendingPerHost:
		return t.refuse(refusal{reason: "too many connections from one host waiting for the tls handshake", host: host})
	}
	if t.entries == nil {
		t.entries = make(map[K]*connectionEntry)
		t.hosts = make(map[string]int)
		t.peers = make(map[string]int)
	}
	t.sequence++
	t.entries[key] = &connectionEntry{host: host, id: t.sequence, openedAt: time.Now().UTC()}
	t.pending++
	t.hosts[host]++
	return refusal{}
}

// recordTLS records the material used by this handshake, not the potentially
// renewed material in use when diagnostics later inspect the connection.
func (t *connectionTable[K]) recordTLS(key K, generation uint64) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if entry := t.entries[key]; entry != nil {
		entry.tlsGeneration = generation
	}
}

// establish moves a connection that completed the TLS handshake, as the certificate
// whose fingerprint is peer, out of the pending budget and into the established one. A
// connection that is established already stays so. One that is refused keeps its pending
// place until it is released, which its closing does.
func (t *connectionTable[K]) establish(key K, peer string) refusal {
	t.lock.Lock()
	defer t.lock.Unlock()
	entry := t.entries[key]
	switch {
	case entry == nil:
		return refusal{reason: "connection is closed"}
	case entry.established:
		return refusal{}
	case t.established >= maxEstablishedConnections:
		return t.refuse(refusal{reason: "too many established connections", host: entry.host, peer: peer})
	case t.peers[peer] >= maxConnectionsPerPeer:
		return t.refuse(refusal{reason: "too many connections from one certificate", host: entry.host, peer: peer})
	}
	t.pending--
	if t.hosts[entry.host]--; t.hosts[entry.host] <= 0 {
		delete(t.hosts, entry.host)
	}
	entry.established, entry.peer = true, peer
	t.established++
	t.peers[peer]++
	return refusal{}
}

// establishAnonymous moves a connection that completed the TLS handshake without a client
// certificate out of the pending budget and into the anonymous one, which is small, and has a
// share of its own for each remote host. A connection that is refused keeps its pending place
// until it is released, which its closing does.
func (t *connectionTable[K]) establishAnonymous(key K) refusal {
	t.lock.Lock()
	defer t.lock.Unlock()
	entry := t.entries[key]
	switch {
	case entry == nil:
		return refusal{reason: "connection is closed"}
	case entry.established || entry.anonymous:
		return refusal{}
	case t.anonymous >= maxAnonymousConnections:
		return t.refuse(refusal{reason: "too many anonymous connections", host: entry.host})
	case t.anonymousHosts[entry.host] >= maxAnonymousPerHost:
		return t.refuse(refusal{reason: "too many anonymous connections from one host", host: entry.host})
	}
	t.pending--
	if t.hosts[entry.host]--; t.hosts[entry.host] <= 0 {
		delete(t.hosts, entry.host)
	}
	if t.anonymousHosts == nil {
		t.anonymousHosts = make(map[string]int)
	}
	entry.anonymous = true
	t.anonymous++
	t.anonymousHosts[entry.host]++
	return refusal{}
}

// release drops a connection that closed, from whichever budget it was in.
func (t *connectionTable[K]) release(key K) {
	t.lock.Lock()
	defer t.lock.Unlock()
	entry := t.entries[key]
	if entry == nil {
		return
	}
	delete(t.entries, key)
	if entry.anonymous {
		t.anonymous--
		if t.anonymousHosts[entry.host]--; t.anonymousHosts[entry.host] <= 0 {
			delete(t.anonymousHosts, entry.host)
		}
		return
	}
	if entry.established {
		t.established--
		if t.peers[entry.peer]--; t.peers[entry.peer] <= 0 {
			delete(t.peers, entry.peer)
		}
		return
	}
	t.pending--
	if t.hosts[entry.host]--; t.hosts[entry.host] <= 0 {
		delete(t.hosts, entry.host)
	}
}

// drain refuses every connection from now on and returns the ones that are held, for the
// caller to close; they leave the table as they close.
func (t *connectionTable[K]) drain() []K {
	t.lock.Lock()
	defer t.lock.Unlock()
	t.closed = true
	keys := make([]K, 0, len(t.entries))
	for key := range t.entries {
		keys = append(keys, key)
	}
	return keys
}

// refuse completes a refusal with whether it is to be reported. It is called with the lock.
func (t *connectionTable[K]) refuse(r refusal) refusal {
	if at := time.Now(); t.lastReport.IsZero() || at.Sub(t.lastReport) >= refusalReportInterval {
		r.report, r.suppressed = true, t.suppressed
		t.lastReport, t.suppressed = at, 0
	} else {
		t.suppressed++
	}
	return r
}

// remoteHost is the address a connection came from, without its port.
func remoteHost(connection net.Conn) string {
	address := connection.RemoteAddr()
	if address == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(address.String())
	if err != nil {
		return address.String()
	}
	return host
}
