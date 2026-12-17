package p2p

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"xdts.io/mysql/internal/transport"
	transportv1 "xdts.io/mysql/proto/transport/v1alpha1"
)

const sessionFrameLimit = 4096
const sessionQueueLimit = 32
const sessionRequestLimit = 64

// Match the existing listener's established-connection budget; handshakes have
// a separate, smaller budget and do not reserve it for the session lifetime.
const sessionPeerLimit = maxEstablishedConnections
const sessionHandshakeTimeout = 5 * time.Second

var errSessionExists = errors.New("peer already has a session candidate")
var errSessionPingBusy = fmt.Errorf("%w: local ping admission exhausted", transport.ErrUnavailable)

// SessionStatus describes a selected candidate or active control session, not business readiness.
type SessionStatus struct {
	PeerID              string `json:"peer_id"`
	ConnectionSessionID string `json:"connection_session_id"`
	Active              bool   `json:"active"`
	Direction           string `json:"direction"`
	LocalAddress        string `json:"local_address"`
	RemoteAddress       string `json:"remote_address"`
}

type sessionWrite struct {
	frame *transportv1.SessionFrame
	sent  chan error
}

type sessionEntry struct {
	id          string
	active      bool
	send        chan sessionWrite
	cancel      context.CancelFunc
	observation SessionStatus
	binding     string
	ctx         context.Context
	remote      *transportv1.SessionHello
	lanes       map[SessionLane]*sessionLane
}

type sessionPending struct {
	peer, session string
	challenge     []byte
	ctx           context.Context
	reply         chan error
}

type sessionState struct {
	peers    map[string]sessionEntry
	dialing  map[string]string
	pending  map[uint64]sessionPending
	sequence uint64
}

// sessionManager owns all mutable session and request state in its event loop.
// Network operations and directory/database reads never execute in that loop.
type sessionManager struct {
	changeMu     sync.Mutex
	changed      chan struct{}
	ctx          context.Context
	cancel       context.CancelFunc
	done         chan struct{}
	commands     chan func(*sessionState)
	slots        chan struct{} // Unauthenticated/control-handshake budget.
	activeSlots  chan struct{} // Full authenticated control-handler lifetime.
	inboundLanes chan struct{} // Unbound inbound lane budget.
	boundLanes   chan struct{} // Full attached/outbound lane-handler lifetime.
	incarnation  string
}

func (m *sessionManager) run() {
	defer close(m.done)
	state := &sessionState{peers: map[string]sessionEntry{}, dialing: map[string]string{}, pending: map[uint64]sessionPending{}}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	defer func() {
		for _, p := range state.peers {
			p.cancel()
		}
		for _, p := range state.pending {
			p.reply <- transport.ErrClosed
		}
	}()
	for {
		select {
		case <-m.ctx.Done():
			return
		case command := <-m.commands:
			command(state)
		case <-ticker.C:
			for id, p := range state.pending {
				if err := p.ctx.Err(); err != nil {
					delete(state.pending, id)
					p.reply <- err
				}
			}
		}
	}
}

// changes returns the notification channel to watch before checking session availability.
func (m *sessionManager) changes() <-chan struct{} {
	m.changeMu.Lock()
	defer m.changeMu.Unlock()
	return m.changed
}
func (m *sessionManager) notify() {
	m.changeMu.Lock()
	defer m.changeMu.Unlock()
	close(m.changed)
	m.changed = make(chan struct{})
}

func (m *sessionManager) submit(ctx context.Context, command func(*sessionState)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.ctx.Done():
		return transport.ErrClosed
	case m.commands <- func(s *sessionState) {
		if ctx.Err() == nil {
			command(s)
		}
	}:
		return nil
	}
}

func (m *sessionManager) change(ctx context.Context, command func(*sessionState) error) error {
	reply := make(chan error, 1)
	if err := m.submit(ctx, func(s *sessionState) { reply <- command(s) }); err != nil {
		return err
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-m.ctx.Done():
		return transport.ErrClosed
	}
}

func (m *sessionManager) claim(ctx context.Context, peer string, entry sessionEntry) error {
	return m.change(ctx, func(s *sessionState) error {
		if _, exists := s.peers[peer]; exists {
			return errSessionExists
		}
		if len(s.peers) >= sessionPeerLimit {
			return transport.ErrUnavailable
		}
		s.peers[peer] = entry
		return nil
	})
}

func (m *sessionManager) activate(ctx context.Context, peer, id string) error {
	return m.change(ctx, func(s *sessionState) error {
		entry, ok := s.peers[peer]
		if !ok || entry.id != id {
			return errForbidden
		}
		m.notify()
		entry.active = true
		s.peers[peer] = entry
		delete(s.dialing, peer) // Only pending attempts consume the dialing budget.
		return nil
	})
}

func (m *sessionManager) remove(peer, id string) {
	// Generation-specific cleanup must survive cancellation of the stream itself.
	ctx, cancel := context.WithTimeout(m.ctx, time.Second)
	defer cancel()
	_ = m.change(ctx, func(s *sessionState) error {
		if entry, ok := s.peers[peer]; ok && entry.id == id {
			delete(s.peers, peer)
			m.notify()
		}
		for request, p := range s.pending {
			if p.peer == peer && p.session == id {
				delete(s.pending, request)
				p.reply <- transport.ErrClosed
			}
		}
		return nil
	})
}

func (m *sessionManager) ping(ctx context.Context, peer string) error {
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	challenge := make([]byte, 32)
	_, _ = rand.Read(challenge)
	reply := make(chan error, 1)
	if err := m.change(bounded, func(s *sessionState) error {
		entry, ok := s.peers[peer]
		if !ok || !entry.active {
			return transport.ErrUnavailable
		}
		if len(s.pending) >= sessionRequestLimit {
			return errSessionPingBusy
		}
		s.sequence++
		frame := &transportv1.SessionFrame{Kind: transportv1.SessionFrame_PING, ConnectionSessionId: entry.id, RequestId: s.sequence, Challenge: challenge}
		select {
		case entry.send <- sessionWrite{frame: frame}:
			s.pending[s.sequence] = sessionPending{peer: peer, session: entry.id, challenge: slices.Clone(challenge), ctx: bounded, reply: reply}
			return nil
		default:
			return errSessionPingBusy
		}
	}); err != nil {
		return err
	}
	select {
	case err := <-reply:
		return err
	case <-bounded.Done():
		return bounded.Err()
	case <-m.ctx.Done():
		return transport.ErrClosed
	}
}

// probe skips a locally unadmitted ping until the next bounded periodic tick.
// Once submitted, timeout, transport failure and invalid replies remain fatal.
func (m *sessionManager) probe(ctx context.Context, peer string) error {
	err := m.ping(ctx, peer)
	if errors.Is(err, errSessionPingBusy) {
		return nil
	}
	return err
}

func (m *sessionManager) pong(ctx context.Context, peer string, frame *transportv1.SessionFrame) error {
	return m.change(ctx, func(s *sessionState) error {
		p, ok := s.pending[frame.RequestId]
		if !ok {
			return nil
		} // A late reply after a caller timeout is harmless.
		if p.peer != peer || p.session != frame.ConnectionSessionId || !bytes.Equal(p.challenge, frame.Challenge) {
			return errForbidden
		}
		delete(s.pending, frame.RequestId)
		p.reply <- nil
		return nil
	})
}

func (m *sessionManager) snapshot(ctx context.Context) ([]SessionStatus, error) {
	out := make(chan []SessionStatus, 1)
	if err := m.submit(ctx, func(s *sessionState) {
		result := make([]SessionStatus, 0, len(s.peers))
		for peer, p := range s.peers {
			status := p.observation
			status.PeerID, status.ConnectionSessionID, status.Active = peer, p.id, p.active
			result = append(result, status)
		}
		slices.SortFunc(result, func(a, b SessionStatus) int { return cmp.Compare(a.PeerID, b.PeerID) })
		out <- result
	}); err != nil {
		return nil, err
	}
	select {
	case result := <-out:
		return result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.ctx.Done():
		return nil, transport.ErrClosed
	}
}

func (m *sessionManager) close() { m.cancel(); <-m.done }

// SessionPing verifies a control round trip on the already committed session.
// It does not refresh application heartbeat, leases or Pipeline readiness.
func (b *Bus) SessionPing(ctx context.Context, peerID string) error {
	if b.sessions == nil {
		return transport.ErrUnavailable
	}
	return b.sessions.ping(ctx, peerID)
}

func newSessionManager(ctx context.Context) *sessionManager {
	ctx, cancel := context.WithCancel(ctx)
	m := &sessionManager{changed: make(chan struct{}), ctx: ctx, cancel: cancel, done: make(chan struct{}), commands: make(chan func(*sessionState), 64), slots: make(chan struct{}, 16), activeSlots: make(chan struct{}, sessionPeerLimit), inboundLanes: make(chan struct{}, 32), boundLanes: make(chan struct{}, 2*sessionPeerLimit), incarnation: rand.Text()}
	go m.run()
	return m
}
