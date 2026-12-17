package p2p

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc/credentials"

	"xdts.io/mysql/internal/mesh"
	"xdts.io/mysql/internal/relay"
	"xdts.io/mysql/internal/transport"
)

// alpnH2 is the application protocol gRPC runs on; both sides of a handshake name it.
var alpnH2 = []string{"h2"}

// handshakeError carries the classified reason a mutual TLS handshake failed, so that the
// caller of an RPC can say why without exposing what the peer sent. gRPC puts the text of the
// error of ClientHandshake in the status it returns.
type handshakeError struct{ reason string }

// Error describes the TLS handshake failure.
func (e *handshakeError) Error() string { return handshakeFailure + e.reason }

// trackedConn is one accepted connection, counted in the listener's connection table. Its
// closing releases its place, whether it was established or is still pending.
type trackedConn struct {
	net.Conn
	release func()
	once    sync.Once
}

// Close closes the connection and releases its listener slot.
func (c *trackedConn) Close() error {
	c.once.Do(c.release)
	return c.Conn.Close()
}

// trackedListener admits every accepted connection into the connection table before the
// server sees it, so that a flood of connections that never complete the handshake cannot
// take the room of the peers that did. A refused connection is closed and the next is
// accepted; a real listener error stops serving.
type trackedListener struct {
	net.Listener
	connections *connectionTable[*trackedConn]
}

// Accept accepts a connection and accounts for it against the listener limit.
func (l *trackedListener) Accept() (net.Conn, error) {
	for {
		raw, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		conn := &trackedConn{Conn: raw}
		conn.release = func() { l.connections.release(conn) }
		if refused := l.connections.admit(conn, remoteHost(raw)); refused.refused() {
			refused.reportRefusal()
			_ = raw.Close()
			continue
		}
		return conn, nil
	}
}

// reportRefusal logs a refused connection, as often as the table says to.
func (refused refusal) reportRefusal() {
	if !refused.report {
		return
	}
	slog.Warn("p2p connection refused",
		slog.String("reason", refused.reason), slog.String("host", refused.host),
		slog.String("peer", refused.peer), slog.Int("suppressed", refused.suppressed))
}

// reportHandshake logs a failed TLS handshake, as often as the table says to. What concerns a
// certificate is a warning; the rest is what anything that reaches the listener can cause,
// and is for whoever looks for it.
func (failed handshakeReport) reportHandshake() {
	if !failed.report {
		return
	}
	if failed.failure.certificate {
		slog.Warn("p2p tls handshake failed",
			slog.String("reason", failed.failure.reason), slog.String("host", failed.host), slog.Int("suppressed", failed.suppressed))
		return
	}
	slog.Debug("p2p tls handshake failed",
		slog.String("reason", failed.failure.reason), slog.String("host", failed.host), slog.Int("suppressed", failed.suppressed))
}

// serverCredentials runs the server side of a mutual TLS handshake inside the connection
// budget. It uses the current local material, so a renewed certificate is presented to new
// connections without a restart.
type serverCredentials struct{ bus *Bus }

// ClientHandshake rejects client use of server credentials.
func (c serverCredentials) ClientHandshake(context.Context, string, net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("server credentials cannot dial")
}

// ServerHandshake authenticates the incoming peer and records the TLS session.
func (c serverCredentials) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	wire := raw
	config, generation := c.bus.serverTLSMaterial()
	if tracked, ok := raw.(*trackedConn); ok {
		c.bus.connections.recordTLS(tracked, generation)
		if stream, ok := tracked.Conn.(*mesh.Conn); ok {
			state := stream.ConnectionState()
			if !validTLSLifetime(state, c.bus.local.leaf()) {
				return nil, nil, errForbidden
			}
			if refused := c.bus.connections.establish(tracked, certificateID(state.PeerCertificates[0])); refused.refused() {
				refused.reportRefusal()
				return nil, nil, transport.ErrNack
			}
			return raw, credentials.TLSInfo{State: state, CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}}, nil
		}
	}
	if c.bus.mesh != nil {
		config.NextProtos = []string{"h2", mesh.DeviceALPN, relay.ALPN}
		_ = raw.SetDeadline(time.Now().Add(c.bus.config.handshakeWindow()))
		var first [1]byte
		if _, err := io.ReadFull(raw, first[:]); err != nil {
			return nil, nil, err
		}
		wire = &prefixedConn{Conn: raw, source: io.MultiReader(bytes.NewReader(first[:]), raw)}
		if first[0] == relay.SessionByte {
			err := c.bus.mesh.AcceptSession(wire, func(id string) bool {
				if tracked, ok := raw.(*trackedConn); ok {
					return !c.bus.connections.establish(tracked, id).refused()
				}
				return false
			})
			if err != nil {
				return nil, nil, err
			}
			return nil, nil, credentials.ErrConnDispatched
		}
		if first[0] != 0x16 {
			return nil, nil, errForbidden
		}
		_ = raw.SetDeadline(time.Time{})
	}
	secured := tls.Server(wire, config)
	ctx, cancel := context.WithTimeout(context.Background(), c.bus.config.handshakeWindow())
	err := secured.HandshakeContext(ctx)
	cancel()
	if err != nil {
		c.bus.connections.handshakeFailed(remoteHost(raw), classifyTLSFailure(err)).reportHandshake()
		return nil, nil, err
	}
	state := secured.ConnectionState()
	// A connection that showed no certificate is an enrollment, or nothing. It is told apart before
	// anything reads its certificates, and it never reaches the gRPC server: no service of this
	// peer is reachable by a caller that has no certificate of the cluster CA.
	if len(state.PeerCertificates) == 0 {
		return nil, nil, c.bus.serveEnrollment(raw, secured, state)
	}
	if !validTLSLifetime(state, c.bus.local.leaf()) {
		return nil, nil, errForbidden
	}
	certificate := certificateID(state.PeerCertificates[0])
	if tracked, ok := raw.(*trackedConn); ok {
		if refused := c.bus.connections.establish(tracked, certificate); refused.refused() {
			refused.reportRefusal()
			return nil, nil, transport.ErrNack
		}
	}
	if (state.NegotiatedProtocol == mesh.DeviceALPN || state.NegotiatedProtocol == relay.ALPN) && c.bus.mesh != nil {
		if generation != c.bus.local.currentGeneration() {
			return nil, nil, errForbidden
		}
		accept := c.bus.mesh.AcceptTLS
		if state.NegotiatedProtocol == relay.ALPN {
			accept = c.bus.mesh.AcceptRelay
		}
		if err := accept(secured); err != nil {
			slog.Warn("device authentication failed", slog.String("error_code", "DEVICE_AUTH"), slog.String("device_id", mesh.DeviceID(state.PeerCertificates[0].Raw)))
			return nil, nil, err
		}
		return nil, nil, credentials.ErrConnDispatched
	}
	return secured, credentials.TLSInfo{State: state, CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}}, nil
}

// Info returns the TLS protocol information used by gRPC.
func (c serverCredentials) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "tls", SecurityVersion: "1.3"}
}

// Clone returns a copy of the transport credentials.
func (c serverCredentials) Clone() credentials.TransportCredentials { return c }

// OverrideServerName leaves the server's local certificate selection unchanged.
func (c serverCredentials) OverrideServerName(string) error { return nil }

// clientCredentials runs the client side of a mutual TLS handshake against one endpoint. The
// material is captured when the connection is made, so a renewal does not change a connection
// in flight; a renewal replaces the connections through rpcClient.rotate instead. A nonempty
// pin requires the public key of the server certificate to be the one the ticket named.
type clientCredentials struct {
	config     *tls.Config
	leaf       *x509.Certificate
	serverName string
	pin        string
	info       *connInfo
}

// ClientHandshake authenticates the remote endpoint before opening the RPC connection.
func (c clientCredentials) ClientHandshake(ctx context.Context, _ string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	config := c.config.Clone()
	config.ServerName = c.serverName
	config.NextProtos = alpnH2
	observed := &observedClientConn{Conn: raw, info: c.info, id: c.info.begin(raw)}
	accepted := false
	defer func() {
		if !accepted {
			_ = observed.Close()
		}
	}()
	if stream, ok := raw.(*mesh.Conn); ok {
		state := stream.ConnectionState()
		if !validTLSLifetime(state, c.leaf) || c.pin == "" || certificateID(state.PeerCertificates[0]) != c.pin || state.PeerCertificates[0].VerifyHostname(c.serverName) != nil {
			return nil, nil, errForbidden
		}
		c.info.record(observed.id, state)
		accepted = true
		return observed, credentials.TLSInfo{State: state, CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}}, nil
	}
	secured := tls.Client(observed, config)
	if err := secured.HandshakeContext(ctx); err != nil {
		return nil, nil, &handshakeError{reason: classifyTLSFailure(err).reason}
	}
	state := secured.ConnectionState()
	if !validTLSLifetime(state, c.leaf) {
		return nil, nil, errForbidden
	}
	if c.pin != "" && certificateID(state.PeerCertificates[0]) != c.pin {
		return nil, nil, errForbidden
	}
	c.info.record(observed.id, state)
	accepted = true
	return secured, credentials.TLSInfo{State: state, CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}}, nil
}

// ServerHandshake rejects server use of client credentials.
func (c clientCredentials) ServerHandshake(net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("client credentials cannot accept")
}

// Info returns the TLS protocol information used by gRPC.
func (c clientCredentials) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "tls", SecurityVersion: "1.3"}
}

// Clone returns a copy of the transport credentials.
func (c clientCredentials) Clone() credentials.TransportCredentials { return c }

// OverrideServerName is not honored: the name that is verified is the host of the endpoint the
// connection was made for, and nothing else may change it.
func (c clientCredentials) OverrideServerName(string) error { return nil }

type prefixedConn struct {
	net.Conn
	source io.Reader
}

// Read replays the inspected prefix before reading from the socket.
func (c *prefixedConn) Read(buf []byte) (int, error) { return c.source.Read(buf) }
