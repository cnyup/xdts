package p2p

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/mesh"
	"xdts.io/mysql/internal/transport"
	transportv1alpha1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// connInfo remembers the TLS state of the last handshake of one connection, so that the lifetime
// of the certificates it was made with is checked again before each call: a handshake validates
// time once, and a connection may outlive the certificate it was made with.
type connInfo struct {
	lock        sync.Mutex
	state       *tls.ConnectionState
	sequence    uint64
	connections map[uint64]ConnectionStatus
}

func (i *connInfo) begin(raw net.Conn) uint64 {
	i.lock.Lock()
	defer i.lock.Unlock()
	i.sequence++
	if i.connections == nil {
		i.connections = make(map[uint64]ConnectionStatus)
	}
	i.connections[i.sequence] = ConnectionStatus{Direction: "outbound", State: "pending", LocalAddress: addressString(raw.LocalAddr()), RemoteAddress: addressString(raw.RemoteAddr()), OpenedAt: time.Now().UTC()}
	return i.sequence
}

func (i *connInfo) record(id uint64, state tls.ConnectionState) {
	i.lock.Lock()
	defer i.lock.Unlock()
	i.state = &state
	if physical, ok := i.connections[id]; ok {
		physical.State, physical.SPKI = "tls_established", certificateID(state.PeerCertificates[0])
		i.connections[id] = physical
	}
}

// valid checks certificate lifetimes once the connection has completed its handshake.
func (i *connInfo) valid(local *x509.Certificate) bool {
	i.lock.Lock()
	defer i.lock.Unlock()
	return i.state == nil || validTLSLifetime(*i.state, local)
}

// clientConn is one gRPC connection to a peer endpoint, made with one generation of the local
// TLS material and pinned to one server certificate. HTTP/2 multiplexes every RPC and stream to
// that peer over it.
type clientConn struct {
	id         uint64
	conn       *grpc.ClientConn
	generation uint64
	info       *connInfo
	// active is the number of calls that use the connection, and retired says that no new call
	// may. The last call to end closes a connection that is retired, so that a renewal of the
	// certificate does not cut off a transfer that is under way. All of these belong to
	// rpcClient.lock.
	active  int
	retired bool
	// stale says that the connection was retired because the material it was made with is out of
	// use, and streams holds the cancel functions of the push streams on it. A transfer has a time
	// of its own and is let finish; a push stream has none, and would go on for as long as the peers
	// do, on a certificate or an authority that is no longer in use, so it is ended and opened again
	// on a connection that is made with the material in use.
	stale   bool
	streams map[uint64]context.CancelFunc
}

// rpcClient keeps one gRPC connection per endpoint and pinned certificate, and replaces them
// when the local TLS material is renewed, so that the certificate a connection presents is the
// current one and not one that ends while it is in use.
type rpcClient struct {
	mesh  *mesh.Node
	lock  sync.Mutex
	conns map[string]*clientConn
	// held includes retired connections until their last in-flight call ends.
	// Both diagnostics and shutdown must account for these live transports.
	held          map[*clientConn]string
	connectionSeq uint64
	// local is the TLS material the connections are made with; a renewal replaces it, and
	// rotate then retires the connections of the generation before.
	local     *localTLS
	timeout   time.Duration
	closed    bool
	streamSeq uint64
}

// peerHandle is a connection to one peer, lent to one call, with the generated client over it.
// A call that fails because the peer could not be reached reports it through failure, which
// retires the connection, so that the next call dials again at once instead of waiting out the
// backoff of a channel that remembers the failure. The call ends its use with done.
type peerHandle struct {
	transportv1alpha1.PeerClient
	client *rpcClient
	key    string
	conn   *clientConn
	once   sync.Once
	// stream is the id under which a push stream of the call is known to the connection, and
	// release frees the context made for it; neither is set for a call that has a time of its own.
	stream  uint64
	release context.CancelFunc
}

// done ends the use of the connection by the call it was lent to. The last call on a connection
// that was retired closes it. It may be called more than once.
func (h *peerHandle) done() {
	h.once.Do(func() {
		h.client.lock.Lock()
		h.conn.active--
		delete(h.conn.streams, h.stream)
		last := h.conn.retired && h.conn.active == 0
		if last {
			delete(h.client.held, h.conn)
		}
		h.client.lock.Unlock()
		if h.release != nil {
			h.release()
		}
		if last {
			_ = h.conn.conn.Close()
		}
	})
}

// pushContext is the context of a call that has no time of its own, a push stream. It ends with
// the context that it is made from, and when the connection is retired because the material it
// was made with is out of use; the stream is then opened again from what it has applied, on a
// connection that is made with the material in use. done frees it.
func (h *peerHandle) pushContext(ctx context.Context) context.Context {
	derived, cancel := context.WithCancel(ctx)
	c := h.client
	c.lock.Lock()
	if h.conn.stale {
		c.lock.Unlock()
		cancel()
		return derived
	}
	c.streamSeq++
	h.stream, h.release = c.streamSeq, cancel
	if h.conn.streams == nil {
		h.conn.streams = map[uint64]context.CancelFunc{}
	}
	h.conn.streams[h.stream] = cancel
	c.lock.Unlock()
	return derived
}

// handle returns the connection to endpoint pinned to certificate, made if there is none that is
// current. A pin that is empty verifies the trust chain only, which is what a Node does when it
// reaches a Manager by a configured address and has no fingerprint of its own. A call whose
// context has ended makes no connection, and gets the context's error.
func (c *rpcClient) handle(ctx context.Context, endpoint, certificate string) (*peerHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	u, err := url.Parse(endpoint)
	if err != nil || !validEndpoint(endpoint) {
		return nil, errInvalid
	}
	key := endpoint + "\x00" + certificate
	// A connection that is replaced is closed once the lock is released: closing one waits for
	// its transports, and every call of the client passes the lock.
	var replaced retirement
	defer func() { replaced.apply() }()
	c.lock.Lock()
	defer c.lock.Unlock()
	if c.closed {
		return nil, transport.ErrClosed
	}
	config, generation := c.local.snapshot()
	leaf := config.Certificates[0].Leaf
	if existing := c.conns[key]; existing != nil {
		if existing.generation == generation && existing.info.valid(leaf) {
			return c.lend(key, existing), nil
		}
		replaced = c.retireLocked(key, existing, true)
	}
	info := &connInfo{}
	creds := clientCredentials{config: config, leaf: leaf, serverName: u.Hostname(), pin: certificate, info: info}
	conn, err := grpc.NewClient("passthrough:///"+u.Host,
		grpc.WithTransportCredentials(creds),
		grpc.WithContextDialer(c.dialer(certificate)),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 2 * time.Second},
			MinConnectTimeout: c.timeout,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.WithIdleTimeout(min(time.Minute, c.timeout)*3/4),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxRPCReply+deliverChunkBytes), grpc.MaxCallSendMsgSize(clientMaxSendSize)),
	)
	if err != nil {
		return nil, unavailableError("P2P RPC connection failed")
	}
	c.connectionSeq++
	made := &clientConn{id: c.connectionSeq, conn: conn, generation: generation, info: info}
	c.conns[key] = made
	c.held[made] = endpoint
	return c.lend(key, made), nil
}

// lend hands a connection out for one call. The caller holds the lock.
func (c *rpcClient) lend(key string, conn *clientConn) *peerHandle {
	conn.active++
	return &peerHandle{PeerClient: transportv1alpha1.NewPeerClient(conn.conn), client: c, key: key, conn: conn}
}

// retire takes a connection out of use because the peer could not be reached on it, see
// retireLocked. What is on it fails by itself.
func (c *rpcClient) retire(key string, conn *clientConn) {
	c.lock.Lock()
	retired := c.retireLocked(key, conn, false)
	c.lock.Unlock()
	retired.apply()
}

// retirement defers stream cancellation and connection closure until after the client lock
// is released.
type retirement struct {
	cancel []context.CancelFunc
	close  *grpc.ClientConn
}

func (r retirement) apply() {
	for _, cancel := range r.cancel {
		cancel()
	}
	if r.close != nil {
		_ = r.close.Close()
	}
}

// retireLocked takes a connection out of use: no new call is made on it, and it is closed once the
// calls that are on it are done. With stale, the connection is out of use because the material it
// was made with is, and its push streams are ended, see clientConn. The caller holds the lock and
// applies the retirement after it released it.
func (c *rpcClient) retireLocked(key string, conn *clientConn, stale bool) retirement {
	if c.conns[key] == conn {
		delete(c.conns, key)
	}
	conn.retired = true
	var retired retirement
	if stale {
		conn.stale = true
		for id, cancel := range conn.streams {
			retired.cancel = append(retired.cancel, cancel)
			delete(conn.streams, id)
		}
	}
	if conn.active == 0 {
		delete(c.held, conn)
		retired.close = conn.conn
	}
	return retired
}

// rotate retires the connections that were made with a generation of the TLS material before the
// one in use, so that they are not used again after a renewal. What is on them is not cut off,
// except for the push streams, which have no end of their own.
func (c *rpcClient) rotate() {
	generation := c.local.currentGeneration()
	var retired []retirement
	c.lock.Lock()
	for key, conn := range c.conns {
		if conn.generation != generation {
			retired = append(retired, c.retireLocked(key, conn, true))
		}
	}
	c.lock.Unlock()
	for _, one := range retired {
		one.apply()
	}
}

// Close shuts down the RPC client and its pooled connections.
func (c *rpcClient) Close() {
	c.lock.Lock()
	c.closed = true
	held := make([]*grpc.ClientConn, 0, len(c.held))
	for conn := range c.held {
		held = append(held, conn.conn)
	}
	clear(c.conns)
	clear(c.held)
	c.lock.Unlock()
	for _, conn := range held {
		_ = conn.Close()
	}
}

// callBudget is the longest a call that carries bodyBytes may take: the base timeout plus the
// time the body needs at the minimum transfer rate.
func (c *rpcClient) callBudget(ctx context.Context, bodyBytes int) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, transport.PublishBudget(c.timeout, bodyBytes))
}

// handshakeFailure is the text the credentials put in the error of a handshake that failed.
const handshakeFailure = "P2P RPC mutual TLS handshake failed: "

// callEndedError is the failure of a call that was canceled or ran out of its time. It is the
// context error that ended the call, which is what a caller that gave the call its context
// looks for, and it is an unavailable peer, as one that does not answer in time is.
type callEndedError struct {
	message string
	cause   error
}

// Error reports why the RPC ended.
func (e callEndedError) Error() string { return e.message }

// Unwrap lets errors.Is recognize both the context error and transport.ErrUnavailable.
func (e callEndedError) Unwrap() []error { return []error{transport.ErrUnavailable, e.cause} }

// failure turns the error of a gRPC call into the transport's own. A peer that could not be
// reached is unavailable, and its connection is dropped so that the next call dials again; a call
// that was canceled or ran out of time is the context error that ended it; a certificate or a
// lifetime that was refused is forbidden; anything else is an invalid exchange. The reason a
// handshake failed is a fixed phrase of the transport's own and is kept, so that the caller can
// say why.
func (h *peerHandle) failure(err error) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.Unavailable:
		h.client.retire(h.key, h.conn)
		// A peer whose certificate is not the one that was pinned, or whose lifetime is over, is
		// refused by the credentials of the connection; it is reached, and it is not who it must be.
		if strings.Contains(status.Convert(err).Message(), errForbidden.Error()) {
			return errForbidden
		}
		return unavailableFromStatus(err)
	case codes.DeadlineExceeded:
		return callEndedError{message: "P2P RPC timed out", cause: context.DeadlineExceeded}
	case codes.Canceled:
		return callEndedError{message: "P2P RPC canceled", cause: context.Canceled}
	case codes.Unauthenticated, codes.PermissionDenied:
		return errForbidden
	default:
		return errInvalid
	}
}

// coordinate runs one coordination request on a Manager. It sends a header that signs the digest
// of the payload, and then the payload; the Manager authorizes the header before it reads the
// payload.
func (c *rpcClient) coordinate(ctx context.Context, endpoint string, auth Authentication, payload []byte) (coordinateResponse, error) {
	handle, err := c.handle(ctx, endpoint, "")
	if err != nil {
		return coordinateResponse{}, err
	}
	defer handle.done()
	bounded, cancel := c.callBudget(ctx, len(payload))
	defer cancel()
	stream, err := handle.Coordinate(bounded)
	if err != nil {
		return coordinateResponse{}, handle.failure(err)
	}
	sendErr := auth.sendSigned(stream, payload)
	// A refusal ends the stream before the payload is sent; the reply says why, so it is read
	// whether or not every frame went out.
	reply, err := stream.CloseAndRecv()
	if err != nil {
		return coordinateResponse{}, handle.failure(err)
	}
	response, err := replyResult(reply)
	if err == nil && sendErr != nil {
		err = handle.failure(sendErr)
	}
	return response, err
}

// renew asks a Manager for a new certificate for the key of this Node. It sends a header that signs
// the digest of the certificate request, and then the request, as for a coordination request.
func (c *rpcClient) renew(ctx context.Context, endpoint string, auth Authentication, request []byte) (Grant, error) {
	handle, err := c.handle(ctx, endpoint, "")
	if err != nil {
		return Grant{}, err
	}
	defer handle.done()
	bounded, cancel := c.callBudget(ctx, len(request))
	defer cancel()
	stream, err := handle.Renew(bounded)
	if err != nil {
		return Grant{}, handle.failure(err)
	}
	sendErr := auth.sendSigned(stream, request)
	reply, err := stream.CloseAndRecv()
	if err != nil {
		return Grant{}, handle.failure(err)
	}
	if reply.GetError() != "" {
		return Grant{}, decodeError(reply.GetError())
	}
	if sendErr != nil {
		return Grant{}, handle.failure(sendErr)
	}
	return grantFromWire(reply.GetGrant()), nil
}

// signedSender is a client stream that carries signed frames.
type signedSender interface {
	Send(*transportv1alpha1.SignedFrame) error
}

// peerCoordinate runs one coordination request on the peer that owns what it is about, pinned to
// that peer's certificate. The header names the caller; a Manager sends the network view of the
// peer after it, and the request comes last.
func (c *rpcClient) peerCoordinate(ctx context.Context, endpoint, certificate string, identity peerIdentity, network *networkView, request coordinateRequest) (coordinateResponse, error) {
	handle, err := c.handle(ctx, endpoint, certificate)
	if err != nil {
		return coordinateResponse{}, err
	}
	defer handle.done()
	message := request.toWire()
	header := &transportv1alpha1.PeerHeader{Peer: identity.toWire(), RequestSize: uint64(proto.Size(message))}
	view := network.toWire()
	if view != nil {
		header.NetworkSize = uint64(proto.Size(view))
	}
	bounded, cancel := c.callBudget(ctx, int(header.NetworkSize+header.RequestSize))
	defer cancel()
	stream, err := handle.PeerCoordinate(bounded)
	if err != nil {
		return coordinateResponse{}, handle.failure(err)
	}
	sendErr := stream.Send(&transportv1alpha1.PeerFrame{Frame: &transportv1alpha1.PeerFrame_Header{Header: header}})
	if sendErr == nil && view != nil {
		sendErr = stream.Send(&transportv1alpha1.PeerFrame{Frame: &transportv1alpha1.PeerFrame_Network{Network: view}})
	}
	if sendErr == nil {
		sendErr = stream.Send(&transportv1alpha1.PeerFrame{Frame: &transportv1alpha1.PeerFrame_Request{Request: message}})
	}
	reply, err := stream.CloseAndRecv()
	if err != nil {
		return coordinateResponse{}, handle.failure(err)
	}
	response, err := replyResult(reply)
	if err == nil && sendErr != nil {
		err = handle.failure(sendErr)
	}
	return response, err
}

// deliver sends one message to a peer as a delivery stream: the ticket first, then the body in
// chunks. It returns the error a refusal names, or nil once the peer has the body on its disk.
func (c *rpcClient) deliver(ctx context.Context, endpoint, certificate, credential string, body []byte) error {
	handle, err := c.handle(ctx, endpoint, certificate)
	if err != nil {
		return err
	}
	defer handle.done()
	bounded, cancel := c.callBudget(ctx, len(body))
	defer cancel()
	stream, err := handle.Deliver(bounded)
	if err != nil {
		return handle.failure(err)
	}
	sendErr := stream.Send(&transportv1alpha1.DeliverFrame{Frame: &transportv1alpha1.DeliverFrame_Credential{Credential: credential}})
	for offset := 0; sendErr == nil && offset < len(body); offset += deliverChunkBytes {
		end := min(offset+deliverChunkBytes, len(body))
		sendErr = stream.Send(&transportv1alpha1.DeliverFrame{Frame: &transportv1alpha1.DeliverFrame_Chunk{Chunk: body[offset:end]}})
	}
	// A refusal ends the stream before the body is sent; the reply says why, so it is read
	// whether or not every frame went out.
	reply, err := stream.CloseAndRecv()
	if err != nil {
		return handle.failure(err)
	}
	if reply.GetError() != "" {
		return decodeError(reply.GetError())
	}
	if sendErr != nil {
		return handle.failure(sendErr)
	}
	return nil
}

// signedBatch is one payload with the authentication that signs its digest.
type signedBatch struct {
	auth    Authentication
	payload []byte
}

// report sends signed batches to a Manager on one report stream, in order, and returns the
// acknowledgements it received, in order. The batches are on the wire together, so a Manager
// that confirms them one after another is not waited for between them. An acknowledgement that
// carries an error ends the exchange, and the acknowledgements before it are still returned.
func (c *rpcClient) report(ctx context.Context, endpoint string, batches []signedBatch, bodyBytes int) ([]*ReportAck, error) {
	handle, err := c.handle(ctx, endpoint, "")
	if err != nil {
		return nil, err
	}
	defer handle.done()
	bounded, cancel := c.callBudget(ctx, bodyBytes)
	defer cancel()
	stream, err := handle.Report(bounded)
	if err != nil {
		return nil, handle.failure(err)
	}
	for _, batch := range batches {
		if err := batch.auth.sendSigned(stream, batch.payload); err != nil {
			// The stream ended early; what the Manager acknowledged before that is still read.
			break
		}
	}
	_ = stream.CloseSend()
	var acks []*ReportAck
	for range batches {
		ack, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				// The Manager ended the stream before it acknowledged every batch.
				return acks, errInvalid
			}
			return acks, handle.failure(err)
		}
		if ack.GetError() != "" {
			return acks, decodeError(ack.GetError())
		}
		acks = append(acks, &ReportAck{Stream: ack.GetStream(), Sequence: ack.GetSequence()})
	}
	return acks, nil
}

// controls opens a control push stream to the authority Node of a pipeline, pinned to its
// certificate. The caller drives the stream, ends it with its context, and calls done on the
// handle it is given when the stream is over.
func (c *rpcClient) controls(ctx context.Context, endpoint, certificate string) (transportv1alpha1.Peer_ControlsClient, *peerHandle, error) {
	handle, err := c.handle(ctx, endpoint, certificate)
	if err != nil {
		return nil, nil, err
	}
	stream, err := handle.Controls(handle.pushContext(ctx))
	if err != nil {
		err = handle.failure(err)
		handle.done()
		return nil, nil, err
	}
	return stream, handle, nil
}

// sendSigned sends the header of a signed exchange, and then its payload.
func (auth Authentication) sendSigned(stream signedSender, payload []byte) error {
	header := &transportv1alpha1.SignedFrame{Frame: &transportv1alpha1.SignedFrame_Header{Header: &transportv1alpha1.SignedHeader{Authentication: auth.toWire(), PayloadSize: uint64(len(payload))}}}
	if err := stream.Send(header); err != nil {
		return err
	}
	return stream.Send(&transportv1alpha1.SignedFrame{Frame: &transportv1alpha1.SignedFrame_Payload{Payload: payload}})
}

func newRPCClient(config Config) (*rpcClient, error) {
	material, err := config.loadMaterial()
	if err != nil {
		return nil, err
	}
	return &rpcClient{conns: map[string]*clientConn{}, held: map[*clientConn]string{}, local: newLocalTLS(material), timeout: config.PublishTimeout}, nil
}

// dialEndpoint dials one peer with a bounded wait, so that an unreachable endpoint fails fast
// instead of holding the whole publication budget. DNS is resolved here; the TLS name is the
// original host, which the credentials verify.
func dialEndpoint(ctx context.Context, address string) (net.Conn, error) {
	bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var dialer net.Dialer
	return dialer.DialContext(bounded, "tcp", address)
}

// unavailableFromStatus is the unavailable error of a status, keeping the reason of a failed
// handshake when it names one and saying only that the peer could not be reached otherwise.
func unavailableFromStatus(err error) error {
	message := status.Convert(err).Message()
	if _, reason, ok := strings.Cut(message, handshakeFailure); ok {
		reason, _, _ = strings.Cut(reason, "\"")
		return unavailableError(handshakeFailure + reason)
	}
	return unavailableError("P2P RPC dial failed")
}

// replyResult turns a coordination reply into a response and the error its code names. A failure
// of the request itself is in the reply; a failure to reach the peer is a transport status.
func replyResult(reply *transportv1alpha1.CoordinateReply) (coordinateResponse, error) {
	response := replyFromWire(reply)
	if reply.GetError() != "" {
		return response, decodeError(reply.GetError())
	}
	return response, nil
}
