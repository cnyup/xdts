package relay

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Stats combines current relay occupancy with cumulative traffic and refusal counters.
type Stats struct {
	Permanent int    `json:"permanent"`
	Active    int    `json:"active"`
	Capacity  int    `json:"capacity"`
	Pending   int    `json:"pending"`
	Bytes     uint64 `json:"bytes"`
	Refused   uint64 `json:"refused"`
	Missing   uint64 `json:"missing"`
	Sessions  uint64 `json:"sessions"`
}

type pair struct {
	devices [2]string
	keys    [2][keySize]byte
	sockets [2]net.Conn
	expires time.Time
}

// Pool owns the lifetime of both sides including unclaimed invitations.
type Pool struct {
	mu                         sync.Mutex
	peers                      map[string]net.Conn
	keys                       map[[keySize]byte]*pair
	pairs                      map[*pair]bool
	capacity                   int
	refused, missing, sessions uint64
	bytes                      atomic.Uint64
	closed                     bool
	wg                         sync.WaitGroup
}

// Stats returns a snapshot of pool activity.
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := Stats{Permanent: len(p.peers), Capacity: p.capacity, Bytes: p.bytes.Load(), Refused: p.refused, Missing: p.missing, Sessions: p.sessions}
	for _, active := range p.pairs {
		if active {
			s.Active++
		} else {
			s.Pending++
		}
	}
	return s
}

// Serve accepts only a caller identity verified by the outer mTLS listener.
func (p *Pool) Serve(ctx context.Context, c net.Conn, device string) error {
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { _ = c.SetDeadline(time.Now()); _ = c.Close() })
	defer stop()
	if len(device) != DeviceSize {
		return ErrProtocol
	}
	_ = c.SetReadDeadline(time.Now().Add(handshake))
	kind, data, err := read(c)
	if err != nil {
		return err
	}
	switch {
	case kind == joinRelayRequest && len(data) == 0:
		return p.register(c, device)
	case kind == connectRequest && len(data) == DeviceSize && device != string(data):
		return p.invite(c, device, string(data))
	}
	return ErrProtocol
}

func (p *Pool) register(c net.Conn, id string) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return net.ErrClosed
	}
	old := p.peers[id]
	p.peers[id] = c
	p.mu.Unlock()
	if old != nil {
		_ = old.SetDeadline(time.Now())
		_ = old.Close()
	}
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.peers[id] == c {
			delete(p.peers, id)
		}
	}()
	if err := write(c, responseOK, nil); err != nil {
		return err
	}
	for {
		_ = c.SetReadDeadline(time.Now().Add(25 * time.Second))
		kind, _, err := read(c)
		if err == nil && kind == pong {
			continue
		}
		if timeout, ok := err.(net.Error); !ok || !timeout.Timeout() {
			return err
		}
		if err = write(c, ping, nil); err != nil {
			return err
		}
		_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
		if kind, _, err = read(c); err != nil || kind != pong {
			return ErrProtocol
		}
	}
}

func (p *Pool) invite(c net.Conn, from, to string) error {
	s := &pair{devices: [2]string{from, to}, expires: time.Now().Add(10 * time.Second)}
	for i := range s.keys {
		rand.Read(s.keys[i][:])
	}
	p.mu.Lock()
	dst := p.peers[to]
	if p.closed || dst == nil {
		p.missing++
		p.mu.Unlock()
		return write(c, responseNotFound, nil)
	}
	if len(p.pairs) >= p.capacity {
		p.refused++
		p.mu.Unlock()
		return write(c, responseFull, nil)
	}
	for _, k := range s.keys {
		p.keys[k] = s
	}
	p.pairs[s] = false
	p.mu.Unlock()
	time.AfterFunc(time.Until(s.expires), func() { p.drop(s, true) })
	if err := write(dst, sessionInvitation, append([]byte(from), s.keys[1][:]...)); err != nil {
		p.drop(s, true)
		return write(c, responseNotFound, nil)
	}
	if err := write(c, sessionInvitation, append([]byte(to), s.keys[0][:]...)); err != nil {
		p.drop(s, true)
		return err
	}
	return nil
}

// Session transfers ownership on success. Admission runs only after the key
// is verified. No bytes past the session header are read before the bridge.
func (p *Pool) Session(c net.Conn, admit func(string) bool) error {
	kind, data, err := read(c)
	if err != nil || kind != joinSessionRequest || len(data) != keySize {
		return ErrProtocol
	}
	k := [keySize]byte(data)
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.keys[k]
	if s == nil || p.closed || !time.Now().Before(s.expires) {
		return ErrProtocol
	}
	i := 0
	if k == s.keys[1] {
		i = 1
	}
	if !admit(s.devices[i]) {
		return ErrFull
	}
	delete(p.keys, k)
	s.sockets[i] = c
	_ = c.SetDeadline(time.Time{})
	if s.sockets[1-i] != nil {
		p.pairs[s] = true
		p.sessions++
		p.wg.Go(func() { p.bridge(s) })
	}
	return nil
}

func (p *Pool) drop(s *pair, pendingOnly bool) {
	p.mu.Lock()
	active, ok := p.pairs[s]
	if !ok || pendingOnly && active {
		p.mu.Unlock()
		return
	}
	for _, k := range s.keys {
		delete(p.keys, k)
	}
	delete(p.pairs, s)
	p.mu.Unlock()
	for _, c := range s.sockets {
		if c != nil {
			_ = c.Close()
		}
	}
}

// Any EOF or stalled write tears down both directions. The two copy loops
// must exit before the bridge releases its worker.
func (p *Pool) bridge(s *pair) {
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Go(func() {
			defer p.drop(s, false)
			src, dst := s.sockets[i], s.sockets[1-i]
			buf := make([]byte, 32<<10)
			for {
				_ = src.SetReadDeadline(time.Now().Add(90 * time.Second))
				n, err := src.Read(buf)
				if n > 0 {
					_ = dst.SetWriteDeadline(time.Now().Add(30 * time.Second))
					m, e := dst.Write(buf[:n])
					p.bytes.Add(uint64(m))
					if e != nil || m != n {
						return
					}
				}
				if err != nil || n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()
	slog.Debug("relay bridge closed", slog.String("transport", "relay"))
}

// Prune invalidates registrations and bridges on directory changes.
func (p *Pool) Prune(allowed map[string]bool) {
	p.mu.Lock()
	var retire []net.Conn
	for id, c := range p.peers {
		if !allowed[id] {
			retire = append(retire, c)
			delete(p.peers, id)
		}
	}
	var stale []*pair
	for s := range p.pairs {
		if !allowed[s.devices[0]] || !allowed[s.devices[1]] {
			stale = append(stale, s)
		}
	}
	p.mu.Unlock()
	for _, c := range retire {
		_ = c.SetDeadline(time.Now())
		_ = c.Close()
	}
	for _, s := range stale {
		p.drop(s, false)
	}
}

// Close stops admission, closes connections and waits for bridges to exit.
func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	p.Prune(nil)
	p.wg.Wait()
}

// New creates a relay pool with the given session capacity.
func New(capacity int) *Pool {
	return &Pool{capacity: capacity, peers: map[string]net.Conn{}, keys: map[[keySize]byte]*pair{}, pairs: map[*pair]bool{}}
}
