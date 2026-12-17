package p2p

import (
	"context"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"net"
	"net/url"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/transport"
	metav1 "xdts.io/mysql/proto/meta/v1"
	transportv1 "xdts.io/mysql/proto/transport/v1alpha1"
)

type sessionStream interface {
	Context() context.Context
	Send(*transportv1.SessionFrame) error
	Recv() (*transportv1.SessionFrame, error)
}

type sessionService struct {
	transportv1.UnimplementedPeerSessionServer
	bus *Bus
}

// Exchange handles the bidirectional peer session.
func (s *sessionService) Exchange(stream grpc.BidiStreamingServer[transportv1.SessionFrame, transportv1.SessionFrame]) error {
	err := s.bus.runSession(stream, "")
	switch {
	case errors.Is(err, errSessionExists):
		return status.Error(codes.AlreadyExists, "peer already has a session candidate")
	case errors.Is(err, errForbidden):
		return status.Error(codes.PermissionDenied, "session identity rejected")
	case errors.Is(err, errInvalid):
		return status.Error(codes.InvalidArgument, "invalid session frame")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "session canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "session deadline exceeded")
	default:
		return err
	}
}

// ConnectSession runs one dedicated, bidirectional control session until ctx or
// the stream ends. It never reconnects or falls back implicitly. The caller owns
// retry scheduling. Business exchanges may request a reusable session on demand.
func (b *Bus) ConnectSession(ctx context.Context, peerID string) error {
	if b.sessions == nil {
		return transport.ErrClosed
	}
	if err := b.sessions.admit(); err != nil {
		return err
	}
	held := true
	release := func() {
		if held {
			<-b.sessions.slots
			held = false
		}
	}
	defer release()
	bounded, cancel := context.WithTimeout(ctx, sessionHandshakeTimeout)
	directory, ready, err := b.diagnosticDirectory(bounded)
	cancel()
	if err != nil {
		return err
	}
	if !ready {
		return errForbidden
	}
	target, ok := directory.peer(peerID)
	if !ok || peerID == b.principal.ID {
		return errForbidden
	}
	endpoint, err := url.Parse(target.Endpoint)
	if err != nil {
		return errInvalid
	}
	config, _ := b.local.snapshot()
	info := &connInfo{}
	conn, err := grpc.NewClient("passthrough:///"+endpoint.Host,
		grpc.WithTransportCredentials(clientCredentials{config: config, leaf: config.Certificates[0].Leaf, serverName: endpoint.Hostname(), pin: target.Certificate, info: info}),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return b.mesh.DialPeer(ctx, peerID)
		}), grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(sessionFrameLimit), grpc.MaxCallSendMsgSize(sessionFrameLimit)),
	)
	if err != nil {
		return err
	}
	defer conn.Close()
	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()
	stop := context.AfterFunc(b.sessions.ctx, streamCancel)
	defer stop()
	// Bound connection establishment before runSession can install its handshake timer.
	timer := time.AfterFunc(sessionHandshakeTimeout, streamCancel)
	stream, err := transportv1.NewPeerSessionClient(conn).Exchange(streamCtx)
	if err != nil {
		timer.Stop()
		return err
	}
	// Context pins this attempt to one physical TLS transport and disables retry.
	_ = stream.Context()
	timer.Stop()
	return b.runSessionWithLanes(stream, peerID, conn, release)
}

func (b *Bus) authenticateSession(ctx context.Context, hello *transportv1.SessionHello, info credentials.TLSInfo, client bool) error {
	if hello == nil || hello.Version != 1 || !metav1.ValidID(hello.PeerId) || hello.PeerId == b.principal.ID || !metav1.ValidID(hello.Incarnation) || len(hello.Nonce) != 64 {
		return errForbidden
	}
	if _, err := hex.DecodeString(hello.Nonce); err != nil {
		return errForbidden
	}
	usage := x509.ExtKeyUsageClientAuth
	if client {
		usage = x509.ExtKeyUsageServerAuth
	}
	if !validTLSLifetime(info.State, b.local.leaf()) || !b.local.trusts(info.State, usage) {
		return errForbidden
	}
	directory, ready, err := b.diagnosticDirectory(ctx)
	if err != nil {
		return err
	}
	if !ready {
		return errForbidden
	}
	expected, ok := directory.peer(hello.PeerId)
	if !ok || expected.Principal.Manager != hello.Manager || expected.Certificate != certificateID(info.State.PeerCertificates[0]) {
		return errForbidden
	}
	return nil
}

func (m *sessionManager) admit() error {
	if m.ctx.Err() != nil {
		return transport.ErrClosed
	}
	select {
	case m.slots <- struct{}{}:
		return nil
	default:
		return status.Error(codes.ResourceExhausted, "session candidate budget exhausted")
	}
}

// runSession has one receive pump and one bounded send owner. Returning from a
// server handler or closing the dedicated client channel interrupts blocked IO.
func (b *Bus) runSession(stream sessionStream, expectedPeer string) error {
	return b.runSessionWithLanes(stream, expectedPeer, nil, nil)
}

func (b *Bus) runSessionWithLanes(stream sessionStream, expectedPeer string, conn *grpc.ClientConn, release func()) error {
	m := b.sessions
	if release == nil {
		if err := m.admit(); err != nil {
			return err
		}
		held := true
		release = func() {
			if held {
				<-m.slots
				held = false
			}
		}
		defer release()
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(m.ctx, cancel)
	defer stop()
	send := make(chan sessionWrite, sessionQueueLimit)
	frames := make(chan *transportv1.SessionFrame, 1)
	failures := make(chan error, 2)
	go func() {
		for {
			frame, err := stream.Recv()
			if err != nil {
				select {
				case failures <- err:
				case <-ctx.Done():
				}
				return
			}
			if !validSessionFrame(frame) {
				select {
				case failures <- errInvalid:
				case <-ctx.Done():
				}
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case write := <-send:
				// A blocked Send must not hold the session beyond a bounded budget.
				watchdog := time.AfterFunc(sessionHandshakeTimeout, cancel)
				err := stream.Send(write.frame)
				watchdog.Stop()
				if write.sent != nil {
					write.sent <- err
				}
				if err != nil {
					select {
					case failures <- err:
					case <-ctx.Done():
					}
					return
				}
			}
		}
	}()
	handshake, handshakeCancel := context.WithTimeout(ctx, sessionHandshakeTimeout)
	defer handshakeCancel()
	write := func(bound context.Context, frame *transportv1.SessionFrame) error {
		done := make(chan error, 1)
		select {
		case send <- sessionWrite{frame: frame, sent: done}:
		case <-bound.Done():
			return bound.Err()
		}
		select {
		case err := <-done:
			return err
		case <-bound.Done():
			return bound.Err()
		}
	}
	read := func(bound context.Context) (*transportv1.SessionFrame, error) {
		select {
		case frame := <-frames:
			return frame, nil
		case err := <-failures:
			return nil, err
		case <-bound.Done():
			return nil, bound.Err()
		}
	}
	nonce, err := newSecret()
	if err != nil {
		return err
	}
	local := &transportv1.SessionHello{Version: 1, PeerId: b.principal.ID, Manager: b.principal.Manager, Incarnation: m.incarnation, Nonce: nonce}
	if err := write(handshake, &transportv1.SessionFrame{Kind: transportv1.SessionFrame_HELLO, Hello: local}); err != nil {
		return err
	}
	first, err := read(handshake)
	if err != nil {
		return err
	}
	tlsInfo, ok := sessionTLS(stream.Context())
	if !ok || first.Kind != transportv1.SessionFrame_HELLO {
		return errForbidden
	}
	remote := first.Hello
	client := expectedPeer != ""
	if client && remote.PeerId != expectedPeer {
		return errForbidden
	}
	if err := b.authenticateSession(handshake, remote, tlsInfo, client); err != nil {
		return err
	}
	select {
	case m.activeSlots <- struct{}{}:
		defer func() { <-m.activeSlots }()
	default:
		return transport.ErrUnavailable
	}
	id := connectionSessionID(local, remote)
	defer m.remove(remote.PeerId, id)
	physical, _ := peer.FromContext(stream.Context())
	direction := "inbound"
	if client {
		direction = "outbound"
	}
	binding, err := sessionTransportBinding(stream.Context())
	if err != nil {
		return err
	}
	entry := sessionEntry{id: id, send: send, cancel: cancel, ctx: ctx, binding: binding, remote: remote.DeepCopy(), lanes: make(map[SessionLane]*sessionLane), observation: SessionStatus{Direction: direction, LocalAddress: addressString(physical.LocalAddr), RemoteAddress: addressString(physical.Addr)}}
	phase := func(kind transportv1.SessionFrame_Kind) error {
		return write(handshake, &transportv1.SessionFrame{Kind: kind, ConnectionSessionId: id})
	}
	expect := func(kind transportv1.SessionFrame_Kind) error {
		frame, err := read(handshake)
		if err != nil {
			return err
		}
		if frame.Kind != kind || frame.ConnectionSessionId != id {
			return errForbidden
		}
		return nil
	}
	if local.PeerId < remote.PeerId {
		if err := m.claim(handshake, remote.PeerId, entry); err != nil {
			return err
		}
		if err := phase(transportv1.SessionFrame_SELECT); err != nil {
			return err
		}
		if err := expect(transportv1.SessionFrame_READY); err != nil {
			return err
		}
		if err := phase(transportv1.SessionFrame_COMMIT); err != nil {
			return err
		}
	} else {
		if err := expect(transportv1.SessionFrame_SELECT); err != nil {
			return err
		}
		if err := m.claim(handshake, remote.PeerId, entry); err != nil {
			return err
		}
		if err := phase(transportv1.SessionFrame_READY); err != nil {
			return err
		}
		if err := expect(transportv1.SessionFrame_COMMIT); err != nil {
			return err
		}
	}
	if err := m.activate(handshake, remote.PeerId, id); err != nil {
		return err
	}
	handshakeCancel()
	release() // The handshake budget is not a lifetime limit on healthy peers.
	if conn != nil {
		for _, lane := range []SessionLane{SessionDataLane, SessionTelemetryLane} {
			go func() {
				if b.openSessionLane(ctx, conn, remote.PeerId, id, binding, lane) != nil {
					cancel()
				}
			}()
		}
	}
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if m.probe(ctx, remote.PeerId) != nil {
					cancel()
					return
				}
			}
		}
	}()
	for {
		bound, release := context.WithTimeout(ctx, 30*time.Second)
		frame, err := read(bound)
		release()
		if err != nil {
			return err
		}
		if frame.ConnectionSessionId != id {
			return errForbidden
		}
		check, finish := context.WithTimeout(ctx, sessionHandshakeTimeout)
		err = b.authenticateSession(check, remote, tlsInfo, client)
		finish()
		if err != nil {
			return err
		}
		switch frame.Kind {
		case transportv1.SessionFrame_PING:
			bound, finish := context.WithTimeout(ctx, sessionHandshakeTimeout)
			err = write(bound, &transportv1.SessionFrame{Kind: transportv1.SessionFrame_PONG, ConnectionSessionId: id, RequestId: frame.RequestId, Challenge: frame.Challenge})
			finish()
			if err != nil {
				return err
			}
		case transportv1.SessionFrame_PONG:
			if err := m.pong(ctx, remote.PeerId, frame); err != nil {
				return err
			}
		default:
			return errInvalid
		}
	}
}

// laneValidator is confined to the lane reader. Validate the immutable TLS
// handshake and grants at bind, at most one second apart thereafter, and on
// every local rotation. Check certificate lifetime and the current in-memory
// membership on every frame. Tickets and report signatures are still checked
// by their respective handlers for every business record.
func (b *Bus) laneValidator(parent context.Context, entry sessionEntry, info credentials.TLSInfo) func() error {
	var generation uint64
	var next time.Time
	peer := entry.remote.PeerId
	cert := certificateID(info.State.PeerCertificates[0])
	return func() error {
		config, current := b.local.snapshot()
		if !validTLSLifetime(info.State, config.Certificates[0].Leaf) {
			return errForbidden
		}
		if b.principal.Manager {
			if !b.mesh.Contains(peer, cert) {
				return errForbidden
			}
		} else {
			b.network.lock.RLock()
			d := b.network.directory
			index, ok := d.byID[peer]
			b.network.lock.RUnlock()
			if !ok || d.view.Peers[index].Certificate != cert || d.view.Peers[index].Principal.Manager != entry.remote.Manager {
				return errForbidden
			}
		}
		if current == generation && time.Now().Before(next) {
			return nil
		}
		ctx, cancel := context.WithTimeout(parent, sessionHandshakeTimeout)
		defer cancel()
		if err := b.authenticateSession(ctx, entry.remote, info, entry.observation.Direction == "outbound"); err != nil {
			return err
		}
		generation = current
		next = time.Now().Add(time.Second)
		return nil
	}
}

func sessionTLS(ctx context.Context) (credentials.TLSInfo, bool) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return credentials.TLSInfo{}, false
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	return info, ok && len(info.State.PeerCertificates) > 0
}

func connectionSessionID(a, b *transportv1.SessionHello) string {
	if a.PeerId > b.PeerId {
		a, b = b, a
	}
	return digest([]byte(a.PeerId + "\x00" + a.Incarnation + "\x00" + a.Nonce + "\x00" + b.PeerId + "\x00" + b.Incarnation + "\x00" + b.Nonce))
}

func validSessionFrame(frame *transportv1.SessionFrame) bool {
	if frame == nil || proto.Size(frame) > sessionFrameLimit || len(frame.ProtoReflect().GetUnknown()) != 0 {
		return false
	}
	if frame.Kind == transportv1.SessionFrame_HELLO {
		return frame.Hello != nil && frame.ConnectionSessionId == "" && frame.RequestId == 0 && len(frame.Challenge) == 0 && len(frame.Hello.ProtoReflect().GetUnknown()) == 0
	}
	if frame.Hello != nil || len(frame.ConnectionSessionId) != 64 {
		return false
	}
	switch frame.Kind {
	case transportv1.SessionFrame_SELECT, transportv1.SessionFrame_READY, transportv1.SessionFrame_COMMIT:
		return frame.RequestId == 0 && len(frame.Challenge) == 0
	case transportv1.SessionFrame_PING, transportv1.SessionFrame_PONG:
		return frame.RequestId > 0 && len(frame.Challenge) == 32
	default:
		return false
	}
}
