package p2p

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/transport"
	transportv1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// Reserve protobuf envelope space inside a lane's fixed payload budget.
const sessionRecordChunk = SessionLanePayloadLimit - 128

// laneBusiness has one receiver/dispatcher and one inbound worker. The outgoing
// gate owns its sequence counter and bounds callers without an unbounded mailbox.
// All handles are generation-specific; cancellation after submission ends that
// generation rather than allowing an ambiguous body to contaminate the next call.
type laneBusiness struct {
	lane      *sessionLane
	cancel    context.CancelFunc
	kind      SessionLane
	gate      chan struct{}
	waiting   chan struct{}
	responses chan *transportv1.SessionRecord
	requests  chan *transportv1.SessionRecord
	done      chan struct{}
	sequence  uint64 // owned by the holder of gate
}

func (l *sessionLane) sendRecord(ctx context.Context, record *transportv1.SessionRecord) error {
	payload, err := proto.Marshal(record)
	if err != nil || len(payload) > SessionLanePayloadLimit {
		return errInvalid
	}
	bounded, cancel := context.WithTimeout(ctx, sessionHandshakeTimeout)
	defer cancel()
	request := laneSend{ctx: bounded, payload: payload, reply: make(chan error, 1)}
	select {
	case l.send <- request:
	case <-bounded.Done():
		return bounded.Err()
	case <-l.ctx.Done():
		return transport.ErrUnavailable
	}
	select {
	case err := <-request.reply:
		return err
	case <-bounded.Done():
		return bounded.Err()
	case <-l.ctx.Done():
		return transport.ErrUnavailable
	}
}

func (x *laneBusiness) run(b *Bus, peer, certificate string) {
	defer close(x.done)
	defer x.cancel()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		x.serve(b, peer, certificate)
	}()
	defer func() { x.cancel(); <-workerDone }()
	for {
		request := laneRead{ctx: x.lane.ctx, reply: make(chan laneReceive, 1)}
		select {
		case x.lane.receive <- request:
		case <-x.lane.ctx.Done():
			return
		}
		// The lane owner always answers a rendezvous it accepted.
		r := <-request.reply
		if r.err != nil {
			return
		}
		var record transportv1.SessionRecord
		if proto.Unmarshal(r.payload, &record) != nil || record.RequestId == 0 || len(record.ProtoReflect().GetUnknown()) != 0 {
			return
		}
		var target chan *transportv1.SessionRecord
		switch record.Kind {
		case transportv1.SessionRecord_READY, transportv1.SessionRecord_RESULT:
			target = x.responses
		case transportv1.SessionRecord_DELIVERY, transportv1.SessionRecord_REPORT, transportv1.SessionRecord_CHUNK, transportv1.SessionRecord_END:
			target = x.requests
		default:
			return
		}
		// Never let a blocked business worker hold the dispatcher indefinitely.
		timer := time.NewTimer(sessionHandshakeTimeout)
		select {
		case target <- &record:
			timer.Stop()
		case <-x.lane.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			return
		}
	}
}

func (x *laneBusiness) next(ctx context.Context) (*transportv1.SessionRecord, error) {
	select {
	case r := <-x.requests:
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-x.lane.ctx.Done():
		return nil, transport.ErrUnavailable
	}
}

// businessBody validates one request's chunks and explicit END. It is used only
// by the inbound worker; deliveries stream to the existing fsync/SQLite inbox.
type businessBody struct {
	x     *laneBusiness
	ctx   context.Context
	id    uint64
	buf   []byte
	ready bool
	ended bool
}

// Read copies the next part of the incoming business message into p.
func (r *businessBody) Read(p []byte) (int, error) {
	if !r.ready {
		if err := r.x.lane.sendRecord(r.ctx, &transportv1.SessionRecord{Kind: transportv1.SessionRecord_READY, RequestId: r.id}); err != nil {
			return 0, err
		}
		r.ready = true
	}
	for len(r.buf) == 0 {
		if r.ended {
			return 0, io.EOF
		}
		frame, err := r.x.next(r.ctx)
		if err != nil {
			return 0, err
		}
		if frame.RequestId != r.id {
			return 0, errInvalid
		}
		switch frame.Kind {
		case transportv1.SessionRecord_END:
			if len(frame.Body) != 0 {
				return 0, errInvalid
			}
			r.ended = true
		case transportv1.SessionRecord_CHUNK:
			if len(frame.Body) == 0 || len(frame.Body) > sessionRecordChunk {
				return 0, errInvalid
			}
			r.buf = frame.Body
		default:
			return 0, errInvalid
		}
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (x *laneBusiness) serve(b *Bus, peer, certificate string) {
	defer x.cancel()
	var previous uint64
	for {
		header, err := x.next(x.lane.ctx)
		if err != nil {
			return
		}
		if header.RequestId <= previous || (x.kind == SessionDataLane && header.Kind != transportv1.SessionRecord_DELIVERY) || (x.kind == SessionTelemetryLane && header.Kind != transportv1.SessionRecord_REPORT) {
			return
		}
		previous = header.RequestId
		// The header is small; size-based body budgets are installed by the
		// original handlers after validating the declared size.
		ctx, cancel := context.WithCancel(x.lane.ctx)
		body := &businessBody{x: x, ctx: ctx, id: header.RequestId}
		ack := &transportv1.ReportAck{}
		if x.kind == SessionDataLane {
			// Bind the durable ticket's sender to the authenticated Session Peer ID,
			// not merely to a certificate which several identities might share.
			ticket, ticketErr := verifyTicket(b.secret, string(header.Body))
			if ticketErr != nil || ticket.Sender != peer {
				err = errForbidden
			} else {
				err = b.receiveDelivery(ctx, time.Now(), string(header.Body), certificate, func(ctx context.Context) io.Reader {
					body.ctx = ctx
					return body
				})
			}
		} else {
			err = b.receiveLaneReport(ctx, peer, certificate, header.Body, body, ack)
		}
		if err != nil {
			ack.Error = errorCode(err)
		}
		payload, marshalErr := proto.Marshal(ack)
		if marshalErr == nil {
			marshalErr = x.lane.sendRecord(ctx, &transportv1.SessionRecord{Kind: transportv1.SessionRecord_RESULT, RequestId: header.RequestId, Body: payload})
		}
		cancel()
		if marshalErr != nil || (body.ready && !body.ended) {
			return // A partial body must never become the next request.
		}
	}
}

func (b *Bus) receiveLaneReport(ctx context.Context, peer, certificate string, encoded []byte, body *businessBody, ack *transportv1.ReportAck) error {
	var header transportv1.SignedHeader
	if proto.Unmarshal(encoded, &header) != nil || header.Authentication == nil || header.Authentication.Id != peer {
		return errForbidden
	}
	result, err := b.acceptReport(ctx, &header, certificate, func(ctx context.Context) ([]byte, error) {
		body.ctx = ctx
		return io.ReadAll(io.LimitReader(body, int64(header.PayloadSize)+1))
	})
	if err == nil {
		proto.Merge(ack, result)
	}
	return err
}

func (x *laneBusiness) response(ctx context.Context, id uint64) (*transportv1.SessionRecord, error) {
	select {
	case r := <-x.responses:
		if r.RequestId != id {
			return nil, errInvalid
		}
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-x.lane.ctx.Done():
		return nil, transport.ErrUnavailable
	}
}

func (x *laneBusiness) exchange(ctx context.Context, kind transportv1.SessionRecord_Kind, header, payload []byte) (*transportv1.ReportAck, error) {
	select {
	case x.waiting <- struct{}{}:
	default:
		return nil, transport.ErrNack
	}
	defer func() { <-x.waiting }()
	select {
	case x.gate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-x.lane.ctx.Done():
		return nil, transport.ErrUnavailable
	}
	defer func() { <-x.gate }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if x.lane.ctx.Err() != nil {
		return nil, transport.ErrUnavailable
	}
	x.sequence++
	id := x.sequence
	complete := false
	defer func() {
		if !complete {
			x.cancel()
		}
	}()
	if err := x.lane.sendRecord(ctx, &transportv1.SessionRecord{Kind: kind, RequestId: id, Body: header}); err != nil {
		return nil, err
	}
	r, err := x.response(ctx, id)
	if err != nil {
		return nil, err
	}
	if r.Kind == transportv1.SessionRecord_RESULT {
		ack, err := businessResult(r)
		// Success before READY would acknowledge a body never transferred.
		if err == nil {
			return nil, errInvalid
		}
		complete = ack != nil
		return nil, err
	}
	if r.Kind != transportv1.SessionRecord_READY || len(r.Body) != 0 {
		return nil, errInvalid
	}
	for offset := 0; offset < len(payload); offset += sessionRecordChunk {
		end := min(offset+sessionRecordChunk, len(payload))
		if err := x.lane.sendRecord(ctx, &transportv1.SessionRecord{Kind: transportv1.SessionRecord_CHUNK, RequestId: id, Body: payload[offset:end]}); err != nil {
			return nil, err
		}
	}
	if err := x.lane.sendRecord(ctx, &transportv1.SessionRecord{Kind: transportv1.SessionRecord_END, RequestId: id}); err != nil {
		return nil, err
	}
	r, err = x.response(ctx, id)
	if err != nil {
		return nil, err
	}
	ack, err := businessResult(r)
	complete = ack != nil
	return ack, err
}

func (b *Bus) businessLane(ctx context.Context, peer string, kind SessionLane) (*laneBusiness, error) {
	if b.sessions == nil {
		return nil, transport.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, sessionHandshakeTimeout)
	defer cancel()
	for {
		changed := b.sessions.changes()
		lane, err := b.sessions.lane(ctx, peer, kind)
		if err == nil {
			if lane.business == nil {
				return nil, transport.ErrUnavailable
			}
			return lane.business, nil
		}
		if !errors.Is(err, transport.ErrUnavailable) {
			return nil, err
		}
		if _, err = b.startBusinessDial(ctx, peer); err != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, transport.ErrUnavailable
		case <-b.sessions.ctx.Done():
			return nil, transport.ErrClosed
		case <-changed:
		}
	}
}

func (b *Bus) startBusinessDial(ctx context.Context, peer string) (bool, error) {
	type result struct {
		started bool
		err     error
	}
	reply := make(chan result, 1)
	if err := b.sessions.submit(ctx, func(s *sessionState) {
		if _, exists := s.peers[peer]; exists || s.dialing[peer] != "" {
			reply <- result{}
			return
		}
		if len(s.dialing) >= 16 {
			reply <- result{err: transport.ErrUnavailable}
			return
		}
		b.lock.Lock()
		defer b.lock.Unlock()
		if b.closed || b.ctx.Err() != nil {
			reply <- result{err: transport.ErrClosed}
			return
		}
		attempt := rand.Text()
		s.dialing[peer] = attempt
		b.workers.Add(1)
		go func() {
			defer b.workers.Done()
			if err := b.ConnectSession(b.ctx, peer); err != nil {
				// Avoid spinning on a rejected or temporarily unavailable peer.
				pause(b.ctx, 100*time.Millisecond)
			}
			cleanup, cancel := context.WithTimeout(b.sessions.ctx, time.Second)
			defer cancel()
			_ = b.sessions.change(cleanup, func(s *sessionState) error {
				if s.dialing[peer] == attempt {
					delete(s.dialing, peer)
					b.sessions.notify()
				}
				return nil
			})
		}()
		reply <- result{started: true}
	}); err != nil {
		return false, err
	}
	select {
	case r := <-reply:
		return r.started, r.err
	case <-ctx.Done():
		return false, ctx.Err()
	case <-b.sessions.ctx.Done():
		return false, transport.ErrClosed
	}
}

func (b *Bus) deliverLane(ctx context.Context, destination signedTicket, payload []byte) error {
	if destination.Endpoint == b.config.Advertise && destination.Certificate == certificateID(b.local.leaf()) {
		ticket, err := verifyTicket(b.secret, destination.Ticket)
		if err != nil || ticket.Sender != b.principal.ID {
			return errForbidden
		}
		return b.receiveDelivery(ctx, time.Now(), destination.Ticket, destination.Certificate, func(context.Context) io.Reader { return bytes.NewReader(payload) })
	}
	directory, ready, err := b.diagnosticDirectory(ctx)
	if err != nil || !ready {
		return transport.ErrUnavailable
	}
	var peer string
	for _, candidate := range directory.view.Peers {
		if candidate.Endpoint == destination.Endpoint && candidate.Certificate == destination.Certificate {
			if peer != "" {
				return errForbidden // An endpoint/SPKI pair is not a unique Peer ID.
			}
			peer = candidate.Principal.ID
		}
	}
	if peer == "" {
		return errForbidden
	}
	x, err := b.businessLane(ctx, peer, SessionDataLane)
	if err != nil {
		return err
	}
	_, err = x.exchange(ctx, transportv1.SessionRecord_DELIVERY, []byte(destination.Ticket), payload)
	return err
}

func newLaneBusiness(lane *sessionLane, kind SessionLane, cancel context.CancelFunc) *laneBusiness {
	return &laneBusiness{lane: lane, kind: kind, cancel: cancel, gate: make(chan struct{}, 1), waiting: make(chan struct{}, 16), responses: make(chan *transportv1.SessionRecord, 2), requests: make(chan *transportv1.SessionRecord, 2), done: make(chan struct{})}
}

func businessResult(r *transportv1.SessionRecord) (*transportv1.ReportAck, error) {
	if r.Kind != transportv1.SessionRecord_RESULT {
		return nil, errInvalid
	}
	ack := &transportv1.ReportAck{}
	if proto.Unmarshal(r.Body, ack) != nil || len(ack.ProtoReflect().GetUnknown()) != 0 {
		return nil, errInvalid
	}
	if ack.Error != "" {
		return ack, decodeError(ack.Error)
	}
	return ack, nil
}
