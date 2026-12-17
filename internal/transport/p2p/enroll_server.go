package p2p

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"time"

	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/transport"
	transportv1alpha1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// serverTLSMaterial returns the current configuration and its generation.
// Only clients offering enrollment alone may connect without a client certificate.
func (b *Bus) serverTLSMaterial() (*tls.Config, uint64) {
	material, generation := b.local.snapshot()
	config := material.Clone()
	config.NextProtos = alpnH2
	if b.enrollerOrNil() == nil {
		return config, generation
	}
	enrollment := config.Clone()
	enrollment.ClientAuth = tls.NoClientCert
	enrollment.ClientCAs = nil
	enrollment.NextProtos = []string{EnrollALPN}
	enrollment.SessionTicketsDisabled = true
	config.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		if len(hello.SupportedProtos) == 1 && hello.SupportedProtos[0] == EnrollALPN {
			return enrollment, nil
		}
		return nil, nil
	}
	return config, generation
}

// serveEnrollment handles one enrollment request per TLS connection. Time and size limits
// bound work before authentication. Invalid tokens are rejected before queuing work for the
// state owner.
func (b *Bus) serveEnrollment(raw net.Conn, secured *tls.Conn, state tls.ConnectionState) error {
	enroller := b.enrollerOrNil()
	if enroller == nil || state.NegotiatedProtocol != EnrollALPN {
		return errForbidden
	}
	if tracked, ok := raw.(*trackedConn); ok {
		if refused := b.connections.establishAnonymous(tracked); refused.refused() {
			refused.reportRefusal()
			return transport.ErrNack
		}
	}
	life := enrollWindow
	_ = raw.SetDeadline(time.Now().Add(life))
	defer func() { _ = secured.Close() }()
	reply := b.answerEnrollment(enroller, secured, remoteHost(raw), life)
	if body, err := proto.Marshal(reply); err == nil {
		_ = writeFrame(secured, body)
	}
	return credentials.ErrConnDispatched
}

// answerEnrollment reads the request and decides it. Every refusal of a caller that did not show a
// token the Manager minted for the node it names is the same, whatever the reason, so that what
// is answered does not tell which nodes there are.
func (b *Bus) answerEnrollment(enroller Enroller, connection io.Reader, host string, life time.Duration) *transportv1alpha1.EnrollReply {
	refuse := func(err error) *transportv1alpha1.EnrollReply {
		return &transportv1alpha1.EnrollReply{Error: errorCode(err)}
	}
	frame, err := readFrame(connection, maxEnrollRequest)
	if err != nil {
		return refuse(errInvalid)
	}
	var request transportv1alpha1.EnrollRequest
	if proto.Unmarshal(frame, &request) != nil || request.GetNodeId() == "" || request.GetToken() == "" || len(request.GetCsr()) == 0 {
		return refuse(errInvalid)
	}
	if err := enroller.Verify(request.GetNodeId(), request.GetToken()); err != nil {
		// What the caller named is not logged: it is the caller's, and no token of the Manager vouches
		// for it.
		if report, suppressed := b.connections.throttle("enrollment token refused"); report {
			slog.Warn("p2p enrollment token refused", slog.String("host", host), slog.Int("suppressed", suppressed))
		}
		return refuse(errForbidden)
	}
	ctx, cancel := context.WithTimeout(b.ctx, life)
	defer cancel()
	grant, err := enroller.Enroll(ctx, EnrollmentRequest{NodeID: request.GetNodeId(), Token: request.GetToken(), CSR: request.GetCsr(), Remote: host})
	if err != nil {
		if errors.Is(err, errForbidden) {
			// The token is one the Manager minted for this node, so the node is named.
			if report, suppressed := b.connections.throttle("enrollment refused"); report {
				slog.Warn("p2p enrollment refused", slog.String("node_id", request.GetNodeId()), slog.String("host", host), slog.Int("suppressed", suppressed))
			}
		}
		return refuse(err)
	}
	return &transportv1alpha1.EnrollReply{Grant: grant.toWire()}
}

// readFrame reads one frame: a length of four bytes, then that many bytes. A frame that is empty
// or larger than limit is invalid, and nothing beyond the length is read for it.
func readFrame(reader io.Reader, limit uint32) ([]byte, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(prefix[:])
	if size == 0 || size > limit {
		return nil, errInvalid
	}
	frame := make([]byte, size)
	if _, err := io.ReadFull(reader, frame); err != nil {
		return nil, err
	}
	return frame, nil
}

// writeFrame writes one frame, in a single write.
func writeFrame(writer io.Writer, body []byte) error {
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame, uint32(len(body)))
	copy(frame[4:], body)
	_, err := writer.Write(frame)
	return err
}
