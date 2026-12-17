package p2p

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"google.golang.org/protobuf/proto"

	transportv1alpha1 "xdts.io/mysql/proto/transport/v1alpha1"
)

// enrollAttempt is the longest that one attempt at one Manager takes, from the dial to the answer.
const enrollAttempt = 5 * time.Second

// ErrEnrollmentRefused is what an enrollment that a Manager refused ends with. A refusal is final: the
// token is not the one the Manager expects, or it has been used, or it has ended. Trying again with
// it cannot succeed, so a Node that is refused does not.
var ErrEnrollmentRefused = errors.New("enrollment refused")

// requestEnrollment asks one Manager for the first certificate of a Node. The connection is made
// with no client certificate, since the Node has none, and says by its application protocol what it
// is for; what it verifies is the Manager, against the authorities that the Node was given.
func (request EnrollmentRequest) requestEnrollment(ctx context.Context, roots *x509.CertPool, endpoint string) (Grant, error) {
	u, err := url.Parse(endpoint)
	if err != nil || !validEndpoint(endpoint) {
		return Grant{}, errInvalid
	}
	body, err := proto.Marshal(&transportv1alpha1.EnrollRequest{NodeId: request.NodeID, Token: request.Token, Csr: request.CSR})
	if err != nil {
		return Grant{}, errInvalid
	}
	bounded, cancel := context.WithTimeout(ctx, enrollAttempt)
	defer cancel()
	dialer := tls.Dialer{
		NetDialer: &net.Dialer{},
		Config:    &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: u.Hostname(), NextProtos: []string{EnrollALPN}},
	}
	connection, err := dialer.DialContext(bounded, "tcp", u.Host)
	if err != nil {
		return Grant{}, unavailableError("P2P enrollment connection failed")
	}
	defer connection.Close()
	if secured, ok := connection.(*tls.Conn); !ok || secured.ConnectionState().NegotiatedProtocol != EnrollALPN {
		return Grant{}, errForbidden
	}
	deadline, _ := bounded.Deadline()
	_ = connection.SetDeadline(deadline)
	if err := writeFrame(connection, body); err != nil {
		return Grant{}, unavailableError("P2P enrollment request failed")
	}
	frame, err := readFrame(connection, maxEnrollReply)
	if err != nil {
		return Grant{}, unavailableError("P2P enrollment reply failed")
	}
	var reply transportv1alpha1.EnrollReply
	if proto.Unmarshal(frame, &reply) != nil {
		return Grant{}, errInvalid
	}
	switch code := reply.GetError(); code {
	case "":
		if reply.GetGrant() == nil {
			return Grant{}, errInvalid
		}
		return grantFromWire(reply.GetGrant()), nil
	case "forbidden", "invalid":
		return Grant{}, fmt.Errorf("%w: %s", ErrEnrollmentRefused, code)
	default:
		return Grant{}, unavailableError("P2P manager is not ready to enroll")
	}
}
