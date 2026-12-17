package p2p

import (
	"context"
	"log/slog"
	"time"
)

const (
	// EnrollALPN is the application protocol that names an enrollment connection. A client that
	// offers it, and only it, is given a TLS connection that needs no client certificate, because
	// the Node that connects has none yet. The Peer service is never served on such a connection.
	EnrollALPN = "xdts-enroll/1"
	// maxEnrollRequest bounds the frame that an enrollment carries: a token, a node id and a
	// certificate request for one key.
	maxEnrollRequest = 8 << 10
	// maxEnrollReply bounds the frame of the answer: a certificate, a CA bundle and a key.
	maxEnrollReply = 64 << 10
	// enrollWindow is how long a connection that asked for an enrollment may last, from the end of its
	// handshake to the end of the answer. The Manager closes it when it has run out, whatever the
	// caller is doing.
	enrollWindow = 10 * time.Second
	// maxRenewRequest bounds the certificate request of a renewal.
	maxRenewRequest = 4 << 10
)

// ErrInvalidRequest indicates a malformed enrollment or renewal request.
var ErrInvalidRequest = errInvalid

// EnrollmentRequest proves possession of a new device key and presents the one-time
// enrollment token.
type EnrollmentRequest struct {
	NodeID string `json:"node_id"`
	Token  string `json:"token"`
	// CSR is the certificate request, in DER, which proves that the Node holds the key. Only its
	// public key is used.
	CSR []byte `json:"csr"`
	// Remote is the host the request came from, for the record that the Manager keeps of it.
	Remote string `json:"remote,omitempty"`
}

// LogValue names the node and the host of an enrollment and leaves the token out of logs.
func (r EnrollmentRequest) LogValue() slog.Value {
	return slog.GroupValue(slog.String("node_id", r.NodeID), slog.String("remote", r.Remote))
}

// Grant carries the signed certificate and CA bundle. Initial enrollment also provides the
// message signing key. The device keeps its private key locally.
type Grant struct {
	Certificate string    `json:"certificate"`
	CA          string    `json:"ca"`
	Secret      string    `json:"secret,omitempty"`
	NotAfter    time.Time `json:"not_after"`
}

// LogValue says when a grant ends and leaves the rest out of logs.
func (g Grant) LogValue() slog.Value {
	return slog.GroupValue(slog.Time("not_after", g.NotAfter))
}

// Enroller lets a manager validate requests and issue node certificates within the state
// owner's transaction.
type Enroller interface {
	// Verify says whether token is one that this Manager could have minted for the node, and has not
	// ended, without reading any state.
	Verify(nodeID, token string) error
	// Enroll gives the node its first certificate. A call that repeats one that was granted, for the
	// same key, is granted again.
	Enroll(ctx context.Context, request EnrollmentRequest) (Grant, error)
	// Renew gives the node a new certificate for the key it has. The node was authenticated by the
	// bus; the Manager checks that the request is for that key.
	Renew(ctx context.Context, nodeID string, csr []byte) (Grant, error)
}

// SetEnroller installs the Manager's certificate issuer before it serves. Nodes cannot enroll or
// renew without one.
func (b *Bus) SetEnroller(enroller Enroller) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.enroller = enroller
}

// enrollerOrNil is the Enroller the bus was given. A bus that is not a Manager never serves one.
func (b *Bus) enrollerOrNil() Enroller {
	if !b.principal.Manager {
		return nil
	}
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.enroller
}
