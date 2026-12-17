package p2p

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/transport"
	transportv1alpha1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// maxCoordinateBody bounds a coordination request: the largest carries a control record or a list
// of queue specifications. A report batch and a network view have bounds of their own.
const maxCoordinateBody = 1 << 20

// peerService binds the generated gRPC service to a bus. Handlers use the verified client
// certificate and bound how long they wait for stream data.
type peerService struct {
	transportv1alpha1.UnimplementedPeerServer
	bus *Bus
}

var errMissingCertificate = status.Error(codes.Unauthenticated, "missing peer certificate")

// Coordinate executes a coordination request of a Node on this Manager.
func (s *peerService) Coordinate(stream transportv1alpha1.Peer_CoordinateServer) error {
	certificate, ok := peerCertificate(stream.Context())
	if !ok {
		return errMissingCertificate
	}
	response, err := s.bus.handleCoordinate(stream.Context(), stream.Recv, certificate)
	return stream.SendAndClose(response.toWire(err))
}

// Renew gives a Node whose certificate is running out a new one for the key it holds.
func (s *peerService) Renew(stream transportv1alpha1.Peer_RenewServer) error {
	certificate, ok := peerCertificate(stream.Context())
	if !ok {
		return errMissingCertificate
	}
	grant, err := s.bus.handleRenew(stream.Context(), stream.Recv, certificate)
	if err != nil {
		return stream.SendAndClose(&transportv1alpha1.RenewReply{Error: errorCode(err)})
	}
	return stream.SendAndClose(&transportv1alpha1.RenewReply{Grant: grant.toWire()})
}

// PeerCoordinate executes a coordination request on this Node, the authority of what it is
// about. A Manager may carry the network view of this Node, which is installed first.
func (s *peerService) PeerCoordinate(stream transportv1alpha1.Peer_PeerCoordinateServer) error {
	certificate, ok := peerCertificate(stream.Context())
	if !ok {
		return errMissingCertificate
	}
	response, err := s.bus.handlePeerCoordinate(stream.Context(), stream.Recv, certificate)
	return stream.SendAndClose(response.toWire(err))
}

// Deliver receives one message into this Node's inbox: the ticket first, then the body in
// chunks, written to disk as it arrives.
func (s *peerService) Deliver(stream transportv1alpha1.Peer_DeliverServer) error {
	certificate, ok := peerCertificate(stream.Context())
	if !ok {
		return errMissingCertificate
	}
	err := s.bus.handleDeliver(stream, certificate)
	return stream.SendAndClose(&transportv1alpha1.DeliverReply{Error: deliverErrorCode(err)})
}

// Report receives the durable report stream of a Node, one signed batch after another, and
// confirms each prefix in the order the batches arrive.
func (s *peerService) Report(stream transportv1alpha1.Peer_ReportServer) error {
	certificate, ok := peerCertificate(stream.Context())
	if !ok {
		return errMissingCertificate
	}
	return s.bus.serveReports(stream, certificate)
}

// Controls pushes the control journal of one pipeline to a reader that opened the stream with
// its cursor.
func (s *peerService) Controls(stream transportv1alpha1.Peer_ControlsServer) error {
	certificate, ok := peerCertificate(stream.Context())
	if !ok {
		return errMissingCertificate
	}
	return s.bus.serveControlsStream(stream, certificate)
}

// signedHeader reads the header of a signed exchange, waiting no longer than the base timeout for
// it, and checks the size it declares against limit. An exchange with no header, or with a
// payload where the header belongs, is invalid.
func (b *Bus) signedHeader(stream context.Context, frames *frameReader[*transportv1alpha1.SignedFrame], limit uint64) (*transportv1alpha1.SignedHeader, error) {
	waiting, stop := context.WithTimeout(stream, b.config.PublishTimeout)
	defer stop()
	frame, err := frames.next(waiting)
	if err != nil {
		return nil, err
	}
	header := frame.GetHeader()
	if header == nil || header.GetPayloadSize() == 0 || header.GetPayloadSize() > limit {
		return nil, errInvalid
	}
	if header.GetAuthentication() == nil {
		return nil, errForbidden
	}
	return header, nil
}

// handleCoordinate authorizes the signed identity, then reads the payload and checks it against
// the digest the signature covered, then executes the request. A sender that cannot be
// authorized has nothing of its payload read or acted on.
func (b *Bus) handleCoordinate(stream context.Context, recv func() (*transportv1alpha1.SignedFrame, error), certificate string) (coordinateResponse, error) {
	started := time.Now()
	if b.coordinator == nil {
		return coordinateResponse{}, errForbidden
	}
	frames := newFrameReader(recv)
	defer frames.stop()
	header, err := b.signedHeader(stream, frames, maxCoordinateBody)
	if err != nil {
		return coordinateResponse{}, wireError(err)
	}
	// The exchange, counted from its start, may take the base timeout plus the time its payload
	// needs at the minimum transfer rate; the sender is given the same allowance.
	bounded, cancel := context.WithDeadline(stream, started.Add(transport.PublishBudget(b.config.PublishTimeout, int(header.GetPayloadSize()))))
	defer cancel()
	b.lock.Lock()
	authorizer := b.authorizer
	b.lock.Unlock()
	if authorizer == nil {
		return coordinateResponse{}, errors.New("P2P authorization unavailable")
	}
	authentication := authenticationFromWire(header.GetAuthentication())
	authentication.Certificate = certificate
	principal, err := authorizer(bounded, authentication)
	if err != nil {
		return coordinateResponse{}, err
	}
	payload, err := signedPayload(bounded, frames, header)
	if err != nil {
		return coordinateResponse{}, wireError(err)
	}
	if authentication.Digest != digest(payload) {
		return coordinateResponse{}, errForbidden
	}
	var message transportv1alpha1.CoordinateRequest
	if err := decodeWire(payload, &message); err != nil {
		return coordinateResponse{}, err
	}
	request := requestFromWire(&message)
	request.Certificate = certificate
	if request.Action == "register" {
		if caller, ok := peer.FromContext(stream); ok {
			principal.ObservedAddress = observedAddress(caller.Addr, principal.Endpoint)
		}
	}
	reply, err := b.coordinator.execute(bounded, principal, request)
	if err == nil && request.Action == "register" && reply.Network != nil && b.mesh != nil {
		if !request.RelayOnly && principal.Relay {
			b.observations.record(principal, request.Links, time.Now())
		}
		if !b.mesh.Current(reply.Network.Version) {
			b.requestMembers()
		}
	}
	return reply, err
}

// handleRenew authorizes the signed identity of a Node, then reads the certificate request that the
// signature covered, and asks the Enroller for a certificate for it. A sender that cannot be
// authorized has nothing of its payload read, as for a coordination request. The Manager checks
// that the request is for the key that the certificate of the Node was issued to.
func (b *Bus) handleRenew(stream context.Context, recv func() (*transportv1alpha1.SignedFrame, error), certificate string) (Grant, error) {
	started := time.Now()
	enroller := b.enrollerOrNil()
	if enroller == nil {
		return Grant{}, errForbidden
	}
	frames := newFrameReader(recv)
	defer frames.stop()
	header, err := b.signedHeader(stream, frames, maxRenewRequest)
	if err != nil {
		return Grant{}, wireError(err)
	}
	bounded, cancel := context.WithDeadline(stream, started.Add(transport.PublishBudget(b.config.PublishTimeout, int(header.GetPayloadSize()))))
	defer cancel()
	b.lock.Lock()
	authorizer := b.authorizer
	b.lock.Unlock()
	if authorizer == nil {
		return Grant{}, errors.New("P2P authorization unavailable")
	}
	authentication := authenticationFromWire(header.GetAuthentication())
	authentication.Certificate = certificate
	principal, err := authorizer(bounded, authentication)
	if err != nil {
		return Grant{}, err
	}
	if principal.Manager || principal.ID != authentication.ID {
		return Grant{}, errForbidden
	}
	payload, err := signedPayload(bounded, frames, header)
	if err != nil {
		return Grant{}, wireError(err)
	}
	if authentication.Digest != digest(payload) {
		return Grant{}, errForbidden
	}
	return enroller.Renew(bounded, principal.ID, payload)
}

// handlePeerCoordinate checks the header against what this Node knows of its caller before
// anything else is read: a Manager that carries a view must be a Manager of the view this Node
// has, and any other caller must be a peer of it, with its certificate and address. The view is
// installed before the request is read, and the caller is checked again against it.
func (b *Bus) handlePeerCoordinate(stream context.Context, recv func() (*transportv1alpha1.PeerFrame, error), certificate string) (coordinateResponse, error) {
	started := time.Now()
	if b.network == nil {
		return coordinateResponse{}, errForbidden
	}
	frames := newFrameReader(recv)
	defer frames.stop()
	waiting, stopWaiting := context.WithTimeout(stream, b.config.PublishTimeout)
	frame, err := frames.next(waiting)
	stopWaiting()
	if err != nil {
		return coordinateResponse{}, wireError(err)
	}
	header := frame.GetHeader()
	if header == nil || header.GetPeer() == nil || header.GetRequestSize() == 0 || header.GetRequestSize() > maxCoordinateBody || header.GetNetworkSize() > maxRPCReply {
		return coordinateResponse{}, errInvalid
	}
	identity := identityFromWire(header.GetPeer())
	if header.GetNetworkSize() > 0 {
		if !b.network.managerCertificate(certificate) {
			return coordinateResponse{}, errForbidden
		}
	} else if err := b.checkCaller(identity, certificate); err != nil {
		return coordinateResponse{}, err
	}
	bounded, cancel := context.WithDeadline(stream, started.Add(transport.PublishBudget(b.config.PublishTimeout, int(header.GetNetworkSize()+header.GetRequestSize()))))
	defer cancel()
	if header.GetNetworkSize() > 0 {
		frame, err := frames.next(bounded)
		if err != nil {
			return coordinateResponse{}, wireError(err)
		}
		network := frame.GetNetwork()
		if network == nil || uint64(proto.Size(network)) != header.GetNetworkSize() {
			return coordinateResponse{}, errInvalid
		}
		if err := b.network.install(bounded, *networkFromWire(network)); err != nil {
			return coordinateResponse{}, err
		}
		if err := b.checkCaller(identity, certificate); err != nil {
			return coordinateResponse{}, err
		}
	}
	frame, err = frames.next(bounded)
	if err != nil {
		return coordinateResponse{}, wireError(err)
	}
	request := frame.GetRequest()
	if request == nil || uint64(proto.Size(request)) != header.GetRequestSize() {
		return coordinateResponse{}, errInvalid
	}
	view, _ := b.network.peer(identity.ID)
	return b.executePeer(bounded, view.Principal, identity, requestFromWire(request), certificate)
}

// checkCaller validates the peer's certificate and advertised endpoint against the local
// directory.
func (b *Bus) checkCaller(identity peerIdentity, certificate string) error {
	if !b.network.initialized() {
		return errForbidden
	}
	view, ok := b.network.peer(identity.ID)
	if !ok || view.Certificate != certificate || view.Endpoint != identity.Endpoint {
		return errForbidden
	}
	return nil
}

// handleDeliver takes one delivery once its ticket is verified and its queue owner has validated
// it, streaming the body to disk under the budget its size earns. The semaphore keeps the number
// of deliveries that are in flight bounded, so that a burst cannot each reserve inbox room before
// the first finds out it does not fit.
func (b *Bus) handleDeliver(stream transportv1alpha1.Peer_DeliverServer, certificate string) error {
	started := time.Now()
	frames := newDeliverStream(stream)
	defer frames.stop()
	// Until the ticket arrives, only the base timeout applies.
	waiting, stopWaiting := context.WithTimeout(stream.Context(), b.config.PublishTimeout)
	credential, err := frames.credential(waiting)
	stopWaiting()
	if err != nil {
		return errInvalid
	}
	return b.receiveDelivery(stream.Context(), started, credential, certificate, func(ctx context.Context) io.Reader {
		frames.begin(ctx)
		return frames
	})
}

func (b *Bus) receiveDelivery(ctx context.Context, started time.Time, credential, certificate string, body func(context.Context) io.Reader) error {
	select {
	case b.deliveries <- struct{}{}:
		defer func() { <-b.deliveries }()
	default:
		return transport.ErrNack
	}
	ticket, err := verifyTicket(b.secret, credential)
	if err != nil || ticket.Receiver != b.principal.ID || ticket.Session != b.session || ticket.Size <= 0 {
		return errForbidden
	}
	// A ticket is for the peer that asked for it. A peer that has one that is not its own, because it
	// was handed over or read off a connection, is not let deliver with it.
	if ticket.Certificate == "" || ticket.Certificate != certificate {
		return errForbidden
	}
	if ticket.Size > int64(transport.MaxMessageSize) {
		return errInvalid
	}
	b.lock.Lock()
	subscription := b.subscriptions[ticket.Queue]
	b.lock.Unlock()
	if subscription == nil || subscription.ctx.Err() != nil {
		return transport.ErrUnroutable
	}
	if _, err := b.call(ctx, coordinateRequest{Action: "validate", Credential: credential}); err != nil {
		return err
	}
	// The delivery, counted from its start, may take the base timeout plus the time its body
	// needs at the minimum transfer rate; the sender is given the same allowance. Nothing of the
	// body has been read before this point.
	bounded, cancel := context.WithDeadline(ctx, started.Add(transport.PublishBudget(b.config.PublishTimeout, int(ticket.Size))))
	defer cancel()
	id := digest([]byte(ticket.Queue + "/" + ticket.Route + "/" + ticket.Digest))
	return b.inbox.putReader(bounded, ticket.Queue, id, ticket.Size, ticket.Digest, body(bounded))
}

// serveReports receives signed report batches from a Node, one after another, and answers each
// with the acknowledgement of the prefix it confirms. A batch that is refused is answered with its
// error, and the stream ends there: the batches behind it are not read.
func (b *Bus) serveReports(stream transportv1alpha1.Peer_ReportServer, certificate string) error {
	if !b.principal.Manager || b.coordinator == nil {
		return stream.Send(&transportv1alpha1.ReportAck{Error: errorCode(errForbidden)})
	}
	frames := newFrameReader(stream.Recv)
	defer frames.stop()
	for {
		ack, err := b.receiveOneReport(stream.Context(), frames, certificate)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return stream.Send(&transportv1alpha1.ReportAck{Error: errorCode(err)})
		}
		if err := stream.Send(ack); err != nil {
			return err
		}
	}
}

// receiveOneReport authorizes the signed header of one report batch, binds it to the sender's
// certificate, reads its payload under the budget its size earns, checks the payload against the
// signed digest, and commits its effects and receipt before it confirms the prefix through the
// last record. It returns io.EOF when the sender ended the stream between batches. The errors of
// the authorizer and of the report handler keep their kinds, so that the sender can tell a
// refusal from a peer that is busy; a stream that failed is unavailable.
func (b *Bus) receiveOneReport(ctx context.Context, frames *frameReader[*transportv1alpha1.SignedFrame], certificate string) (*transportv1alpha1.ReportAck, error) {
	header, err := b.signedHeader(ctx, frames, maxReportBatch)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		return nil, wireError(err)
	}
	return b.acceptReport(ctx, header, certificate, func(ctx context.Context) ([]byte, error) {
		return signedPayload(ctx, frames, header)
	})
}

func (b *Bus) acceptReport(ctx context.Context, header *transportv1alpha1.SignedHeader, certificate string, readPayload func(context.Context) ([]byte, error)) (*transportv1alpha1.ReportAck, error) {
	if !b.principal.Manager || b.coordinator == nil {
		return nil, errForbidden
	}
	if header == nil || header.PayloadSize == 0 || header.PayloadSize > maxReportBatch {
		return nil, errInvalid
	}
	if header.Authentication == nil {
		return nil, errForbidden
	}
	started := time.Now()
	bounded, cancel := context.WithDeadline(ctx, started.Add(transport.PublishBudget(b.config.PublishTimeout, int(header.GetPayloadSize()))))
	defer cancel()
	b.lock.Lock()
	authorizer, handler := b.authorizer, b.reportHandler
	b.lock.Unlock()
	if authorizer == nil || handler == nil {
		return nil, transport.ErrNack
	}
	authentication := authenticationFromWire(header.GetAuthentication())
	authentication.Certificate = certificate
	principal, err := authorizer(bounded, authentication)
	if err != nil || principal.Manager || principal.ID != authentication.ID {
		return nil, errForbidden
	}
	node, err := b.networkPeer(bounded, principal.ID)
	if err != nil || node.Certificate != certificate {
		return nil, errForbidden
	}
	payload, err := readPayload(bounded)
	if err != nil {
		return nil, wireError(err)
	}
	if uint64(len(payload)) != header.PayloadSize || authentication.Digest != digest(payload) {
		return nil, errForbidden
	}
	batch, err := DecodeReportBatch(payload)
	if err != nil || batch.NodeID != principal.ID {
		return nil, errForbidden
	}
	if err := handler(bounded, batch); err != nil {
		return nil, err
	}
	return &transportv1alpha1.ReportAck{Stream: batch.Stream, Sequence: batch.Records[len(batch.Records)-1].Sequence}, nil
}

// peerCertificate is the fingerprint of the public key of the certificate the connected peer
// presented. The credentials require a client certificate of the cluster CA, so it is always
// there; a connection whose certificate was not verified against it has none to give.
func peerCertificate(ctx context.Context) (string, bool) {
	info, ok := peer.FromContext(ctx)
	if !ok {
		return "", false
	}
	tlsInfo, ok := info.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 || len(tlsInfo.State.VerifiedChains) == 0 {
		return "", false
	}
	return certificateID(tlsInfo.State.PeerCertificates[0]), true
}

// deliverErrorCode is the code of a delivery failure, or empty when it was accepted.
func deliverErrorCode(err error) string {
	if err == nil {
		return ""
	}
	return errorCode(err)
}

// signedPayload reads the payload that a header announced. It is as long as the header said.
func signedPayload(ctx context.Context, frames *frameReader[*transportv1alpha1.SignedFrame], header *transportv1alpha1.SignedHeader) ([]byte, error) {
	frame, err := frames.next(ctx)
	if err != nil {
		return nil, err
	}
	payload := frame.GetPayload()
	if payload == nil || uint64(len(payload)) != header.GetPayloadSize() {
		return nil, errInvalid
	}
	return payload, nil
}

// wireError is the error to answer a failure to read a frame with: what the exchange did wrong is
// invalid, and a read that ran out of time or was cut is what it is.
func wireError(err error) error {
	switch {
	case errors.Is(err, errForbidden), errors.Is(err, errInvalid):
		return err
	case errors.Is(err, io.EOF):
		return errInvalid
	default:
		return unavailableError("P2P stream failed")
	}
}

// Only the remote transport address is eligible for global discovery.
// Keep private, link-local and loopback addresses off the public route list.
func observedAddress(addr net.Addr, endpoint string) string {
	if addr == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(addr.String())
	ip := net.ParseIP(host)
	u, e := url.Parse(endpoint)
	if err != nil || e != nil || ip == nil || !ip.IsGlobalUnicast() || ip.IsPrivate() || u.Port() == "" {
		return ""
	}
	return net.JoinHostPort(ip.String(), u.Port())
}
