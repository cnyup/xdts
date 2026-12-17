package p2p

import (
	"context"
	"encoding/hex"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/transport"
	transportv1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// SessionLane identifies an independently flow-controlled bulk stream.
type SessionLane uint8

const (
	// SessionDataLane carries delivery records and their business results.
	SessionDataLane SessionLane = 1
	// SessionTelemetryLane carries ordered report batches and their results.
	SessionTelemetryLane SessionLane = 2
	// SessionLanePayloadLimit is the maximum payload of one lane record.
	SessionLanePayloadLimit = 32 * 1024
	sessionLaneWindow       = 128 * 1024
	sessionLaneFrameLimit   = SessionLanePayloadLimit + 1024
	sessionLaneQueueLimit   = 32
)

type laneStream interface {
	Context() context.Context
	Send(*transportv1.SessionLaneFrame) error
	Recv() (*transportv1.SessionLaneFrame, error)
}

type laneSend struct {
	ctx     context.Context
	payload []byte
	reply   chan error
}

type laneReceive struct {
	payload []byte
	err     error
}

type laneWrite struct {
	frame *transportv1.SessionLaneFrame
	reply chan error
}

type laneRead struct {
	ctx   context.Context
	reply chan laneReceive
}

// sessionLane owns its credit counters, sequence numbers and receive queue in run.
// Other goroutines exchange owned records through bounded channels only.
type sessionLane struct {
	ctx      context.Context
	send     chan laneSend
	receive  chan laneRead
	business *laneBusiness // Immutable generation-specific business handle.
}

func (m *sessionManager) attachLane(ctx context.Context, peer, id, binding string, kind SessionLane, lane *sessionLane) (sessionEntry, error) {
	type result struct {
		entry sessionEntry
		err   error
	}
	reply := make(chan result, 1)
	if err := m.submit(ctx, func(s *sessionState) {
		entry, ok := s.peers[peer]
		switch {
		case !ok || entry.id != id || entry.binding != binding || binding == "" || entry.ctx == nil || entry.ctx.Err() != nil:
			reply <- result{err: errForbidden}
		case !entry.active:
			reply <- result{err: transport.ErrUnavailable}
		case entry.lanes[kind] != nil:
			reply <- result{err: errSessionExists}
		default:
			entry.lanes[kind] = lane
			m.notify()
			context.AfterFunc(lane.ctx, entry.cancel)
			entry.lanes = nil // Never return the owner's mutable map.
			reply <- result{entry: entry}
		}
	}); err != nil {
		return sessionEntry{}, err
	}
	select {
	case r := <-reply:
		return r.entry, r.err
	case <-ctx.Done():
		return sessionEntry{}, ctx.Err()
	case <-m.ctx.Done():
		return sessionEntry{}, transport.ErrClosed
	}
}

func (m *sessionManager) lane(ctx context.Context, peer string, kind SessionLane) (*sessionLane, error) {
	reply := make(chan *sessionLane, 1)
	if err := m.submit(ctx, func(s *sessionState) {
		entry, ok := s.peers[peer]
		var lane *sessionLane
		if ok && entry.active && entry.ctx != nil && entry.ctx.Err() == nil {
			lane = entry.lanes[kind]
		}
		reply <- lane
	}); err != nil {
		return nil, err
	}
	select {
	case lane := <-reply:
		if lane == nil || lane.ctx.Err() != nil {
			return nil, transport.ErrUnavailable
		}
		return lane, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.ctx.Done():
		return nil, transport.ErrClosed
	}
}

// SendSessionLane sends one ordered record. Success means a local stream write,
// NOT remote consumption or durable receipt. Errors after submission are ambiguous;
// business callers must retain their own durable IDs, retries and acknowledgements.
// Queue saturation fails immediately; waiting for peer credit is bounded to 5 seconds.
// Production buses reserve lanes for business records and return ErrUnavailable.
func (b *Bus) SendSessionLane(ctx context.Context, peer string, kind SessionLane, payload []byte) error {
	if !kind.valid() || len(payload) == 0 || len(payload) > SessionLanePayloadLimit {
		return errInvalid
	}
	if b.sessions == nil || b.businessLanes {
		return transport.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, sessionHandshakeTimeout)
	defer cancel()
	lane, err := b.sessions.lane(ctx, peer, kind)
	if err != nil {
		return err
	}
	request := laneSend{ctx: ctx, payload: slices.Clone(payload), reply: make(chan error, 1)}
	select {
	case lane.send <- request:
	case <-ctx.Done():
		return ctx.Err()
	case <-lane.ctx.Done():
		return transport.ErrClosed
	default:
		return transport.ErrUnavailable
	}
	select {
	case err := <-request.reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-lane.ctx.Done():
		return transport.ErrClosed
	}
}

// ReceiveSessionLane transfers ownership of the next record to its caller and
// returns receive credit. It is not a durable ACK: consumers must bound their own
// work and persist/acknowledge records using their business protocol separately.
// Production buses reserve lanes for business records and return ErrUnavailable.
func (b *Bus) ReceiveSessionLane(ctx context.Context, peer string, kind SessionLane) ([]byte, error) {
	if !kind.valid() {
		return nil, errInvalid
	}
	if b.sessions == nil || b.businessLanes {
		return nil, transport.ErrUnavailable
	}
	bound, cancel := context.WithTimeout(ctx, sessionHandshakeTimeout)
	lane, err := b.sessions.lane(bound, peer, kind)
	cancel()
	if err != nil {
		return nil, err
	}
	// An unbuffered rendezvous prevents a cancelled queued receiver from taking
	// a future record. Once accepted, always return the transferred record.
	request := laneRead{ctx: ctx, reply: make(chan laneReceive, 1)}
	select {
	case lane.receive <- request:
		result := <-request.reply
		return result.payload, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-lane.ctx.Done():
		return nil, transport.ErrClosed
	}
}

func (b *Bus) openSessionLane(ctx context.Context, conn *grpc.ClientConn, peer, id, binding string, kind SessionLane) error {
	// Creating a stream can wait for transport readiness; bound that separately
	// from the established stream's lifetime, as with the control handshake.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	timer := time.AfterFunc(sessionHandshakeTimeout, cancel)
	stream, err := transportv1.NewPeerSessionClient(conn).ExchangeLane(ctx,
		grpc.MaxCallRecvMsgSize(sessionLaneFrameLimit), grpc.MaxCallSendMsgSize(sessionLaneFrameLimit))
	if err != nil {
		timer.Stop()
		return err
	}
	actual, err := sessionTransportBinding(stream.Context())
	timer.Stop()
	if err != nil || actual != binding {
		return errForbidden
	}
	return b.runLane(stream, peer, id, kind, nil, nil)
}

// ExchangeLane handles a dedicated lane of an authenticated session.
func (s *sessionService) ExchangeLane(stream grpc.BidiStreamingServer[transportv1.SessionLaneFrame, transportv1.SessionLaneFrame]) error {
	// Bound untrusted/unbound streams before the first Recv. After authenticated
	// attachment, the selected-session budget and two lanes per peer bound buffers.
	m := s.bus.sessions
	if m.ctx.Err() != nil {
		return status.Error(codes.Unavailable, "session manager closed")
	}
	select {
	case m.inboundLanes <- struct{}{}:
	default:
		return status.Error(codes.ResourceExhausted, "inbound lane budget exhausted")
	}
	held := true
	release := func() {
		if held {
			<-m.inboundLanes
			held = false
		}
	}
	defer release()
	// The first receive must also be bounded. Returning the handler interrupts Recv.
	ctx, cancel := context.WithTimeout(stream.Context(), sessionHandshakeTimeout)
	defer cancel()
	first := make(chan *transportv1.SessionLaneFrame, 1)
	failed := make(chan error, 1)
	go func() {
		frame, err := stream.Recv()
		if err != nil {
			failed <- err
		} else {
			first <- frame
		}
	}()
	select {
	case frame := <-first:
		if !validLaneFrame(frame) || frame.Kind != transportv1.SessionLaneFrame_BIND {
			return status.Error(codes.InvalidArgument, "invalid lane binding")
		}
		if err := s.bus.runLane(stream, frame.PeerId, frame.ConnectionSessionId, SessionLane(frame.Lane), frame, release); err != nil {
			return status.Error(codes.PermissionDenied, "session lane ended")
		}
		return nil
	case err := <-failed:
		return err
	case <-ctx.Done():
		return status.Error(codes.DeadlineExceeded, "lane binding timed out")
	}
}

func (b *Bus) runLane(stream laneStream, peer, id string, kind SessionLane, first *transportv1.SessionLaneFrame, release func()) error {
	binding, err := sessionTransportBinding(stream.Context())
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stopManager := context.AfterFunc(b.sessions.ctx, cancel)
	defer stopManager()
	select {
	case b.sessions.boundLanes <- struct{}{}:
		defer func() { <-b.sessions.boundLanes }()
	default:
		return transport.ErrUnavailable
	}
	lane := &sessionLane{ctx: ctx, send: make(chan laneSend, sessionLaneQueueLimit), receive: make(chan laneRead)}
	if b.businessLanes {
		lane.business = newLaneBusiness(lane, kind, cancel)
	}
	bound, finish := context.WithTimeout(ctx, sessionHandshakeTimeout)
	// COMMIT may have reached the dialing peer just before the local activation
	// command. Wait only for that matching candidate, never for a different ID/TLS.
	var entry sessionEntry
	for {
		entry, err = b.sessions.attachLane(bound, peer, id, binding, kind, lane)
		if err != transport.ErrUnavailable {
			break
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-bound.Done():
			timer.Stop()
			err = bound.Err()
		case <-timer.C:
		}
		if err != transport.ErrUnavailable {
			break
		}
	}
	finish()
	if err != nil {
		return err
	}
	// A bound lane is part of this generation: failure closes the entire session,
	// rather than silently replacing a lane and reusing its old credit ledger.
	defer entry.cancel()
	stop := context.AfterFunc(entry.ctx, cancel)
	defer stop()
	info, ok := sessionTLS(stream.Context())
	if !ok {
		return errForbidden
	}
	check := b.laneValidator(ctx, entry, info)
	if err := check(); err != nil {
		return err
	}
	if release != nil {
		release() // Authenticated attachment is bounded by the selected peer entry.
	}
	if lane.business != nil {
		b.lock.Lock()
		if b.closed || b.ctx.Err() != nil {
			b.lock.Unlock()
			return transport.ErrClosed
		}
		b.workers.Add(1)
		b.lock.Unlock()
		go lane.business.run(b, peer, certificateID(info.State.PeerCertificates[0]))
		defer func() { cancel(); <-lane.business.done; b.workers.Done() }()
	}
	return lane.run(stream, b.principal.ID, peer, id, kind, first, cancel, check)
}

func (l *sessionLane) run(stream laneStream, self, peer, id string, kind SessionLane, first *transportv1.SessionLaneFrame, cancel context.CancelFunc, check func() error) error {
	frames := make(chan *transportv1.SessionLaneFrame, 1)
	if first != nil {
		frames <- first
	}
	writes := make(chan laneWrite, 1)
	failed := make(chan error, 2)
	// Only this goroutine writes to the stream. The owner never waits in Send.
	go func() {
		for {
			select {
			case <-l.ctx.Done():
				return
			case write := <-writes:
				watchdog := time.AfterFunc(sessionHandshakeTimeout, cancel)
				err := stream.Send(write.frame)
				watchdog.Stop()
				if write.reply != nil {
					write.reply <- err
				}
				if err != nil {
					failed <- err
					return
				}
			}
		}
	}()
	go func() {
		for {
			f, err := stream.Recv()
			if err != nil {
				failed <- err
				return
			}
			select {
			case frames <- f:
			case <-l.ctx.Done():
				return
			}
		}
	}()
	makeFrame := func(k transportv1.SessionLaneFrame_Kind) *transportv1.SessionLaneFrame {
		return &transportv1.SessionLaneFrame{Kind: k, Lane: transportv1.SessionLaneFrame_Lane(kind), ConnectionSessionId: id}
	}
	bind := makeFrame(transportv1.SessionLaneFrame_BIND)
	bind.PeerId, bind.Credit = self, sessionLaneWindow
	writes <- laneWrite{frame: bind}
	var remoteBound bool
	var sent, consumed, remoteConsumed, received, grantedConsumed uint64
	var sendSequence, receiveSequence, creditSequence uint64
	// At most window/minimum-charge records are live in either direction.
	var incoming []*transportv1.SessionLaneFrame
	ledger := make(map[uint64]uint64)
	var pending *laneSend
	var credit *transportv1.SessionLaneFrame
	handshake := time.NewTimer(sessionHandshakeTimeout)
	defer handshake.Stop()
	var deadline <-chan time.Time = handshake.C
	for {
		var read chan laneRead
		if len(incoming) > 0 {
			read = l.receive
		}
		var send chan laneSend
		if pending == nil {
			send = l.send
		}
		var output chan laneWrite
		var next *transportv1.SessionLaneFrame
		var receipt chan error
		if credit != nil {
			output, next = writes, credit
		} else if remoteBound && pending != nil {
			if err := pending.ctx.Err(); err != nil {
				pending.reply <- err
				pending = nil
			} else if laneCost(pending.payload) <= sessionLaneWindow-(sent-remoteConsumed) {
				output, receipt = writes, pending.reply
				next = makeFrame(transportv1.SessionLaneFrame_DATA)
				next.Sequence, next.Payload = sendSequence+1, pending.payload
			}
		}
		var requestDone <-chan struct{}
		if pending != nil {
			requestDone = pending.ctx.Done()
		}
		select {
		case <-l.ctx.Done():
			return transport.ErrClosed
		case <-deadline:
			return context.DeadlineExceeded
		case err := <-failed:
			return err
		case <-requestDone:
			pending.reply <- pending.ctx.Err()
			pending = nil
		case request := <-send:
			pending = &request
		case request := <-read:
			if err := request.ctx.Err(); err != nil {
				request.reply <- laneReceive{err: err}
				continue
			}
			f := incoming[0]
			incoming[0] = nil
			incoming = incoming[1:]
			consumed += laneCost(f.Payload)
			credit = makeFrame(transportv1.SessionLaneFrame_CREDIT)
			credit.Sequence, credit.Credit = f.Sequence, consumed
			request.reply <- laneReceive{payload: f.Payload}
		case output <- laneWrite{frame: next, reply: receipt}:
			if next.Kind == transportv1.SessionLaneFrame_CREDIT {
				grantedConsumed = next.Credit
				credit = nil
			} else {
				sendSequence++
				sent += laneCost(next.Payload)
				ledger[sendSequence] = sent
				pending = nil
			}
		case f := <-frames:
			if !validLaneFrame(f) || f.ConnectionSessionId != id || SessionLane(f.Lane) != kind {
				return errInvalid
			}
			if err := check(); err != nil {
				return err
			}
			if !remoteBound {
				if f.Kind != transportv1.SessionLaneFrame_BIND || f.PeerId != peer {
					return errForbidden
				}
				remoteBound = true
				handshake.Stop()
				deadline = nil
				continue
			}
			switch f.Kind {
			case transportv1.SessionLaneFrame_DATA:
				cost := laneCost(f.Payload)
				if f.Sequence != receiveSequence+1 || cost > sessionLaneWindow-(received-grantedConsumed) {
					return errForbidden
				}
				receiveSequence++
				received += cost
				incoming = append(incoming, f)
			case transportv1.SessionLaneFrame_CREDIT:
				expected, ok := ledger[f.Sequence]
				if !ok || f.Sequence <= creditSequence || f.Credit != expected || f.Credit <= remoteConsumed || f.Credit > sent {
					return errForbidden
				}
				creditSequence, remoteConsumed = f.Sequence, f.Credit
				for seq := range ledger {
					if seq <= creditSequence {
						delete(ledger, seq)
					}
				}
			default:
				return errInvalid
			}
		}
	}
}

func (lane SessionLane) valid() bool {
	return lane == SessionDataLane || lane == SessionTelemetryLane
}

// sessionTransportBinding is private local state, never a wire bearer token.
// A TLS exporter changes for every handshake even with identical certificates,
// addresses or resumed TLS sessions, and is identical across streams of one TLS connection.
func sessionTransportBinding(ctx context.Context) (string, error) {
	info, ok := sessionTLS(ctx)
	if !ok {
		return "", errForbidden
	}
	key, err := info.State.ExportKeyingMaterial("EXPORTER-xdts-peer-session-lanes-v1", nil, 32)
	if err != nil {
		return "", errForbidden
	}
	return hex.EncodeToString(key), nil
}

func laneCost(payload []byte) uint64 {
	// Charge framing and a minimum record size too, so tiny messages cannot
	// turn a bounded byte window into an unbounded number of queued objects.
	return uint64(max(1024, len(payload)+128))
}

func validLaneFrame(f *transportv1.SessionLaneFrame) bool {
	if f == nil || (f.Lane != transportv1.SessionLaneFrame_DATA_LANE && f.Lane != transportv1.SessionLaneFrame_TELEMETRY_LANE) || len(f.ConnectionSessionId) != 64 || len(f.ProtoReflect().GetUnknown()) != 0 || proto.Size(f) > sessionLaneFrameLimit {
		return false
	}
	switch f.Kind {
	case transportv1.SessionLaneFrame_BIND:
		return f.PeerId != "" && f.Sequence == 0 && f.Credit == sessionLaneWindow && len(f.Payload) == 0
	case transportv1.SessionLaneFrame_DATA:
		return f.PeerId == "" && f.Sequence > 0 && f.Credit == 0 && len(f.Payload) > 0 && len(f.Payload) <= SessionLanePayloadLimit
	case transportv1.SessionLaneFrame_CREDIT:
		return f.PeerId == "" && f.Sequence > 0 && f.Credit > 0 && len(f.Payload) == 0
	default:
		return false
	}
}
