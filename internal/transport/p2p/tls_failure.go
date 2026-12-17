package p2p

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"strings"
)

// tlsFailure is why a TLS handshake did not complete, in words of the transport's own: what
// the peer sent, its names and its certificates, are not in it, so it may go into a log and
// into the text of an error as it is.
type tlsFailure struct {
	reason string
	// certificate is whether the failure is about a certificate, one that the peer presented
	// or one that the peer refused. Those are for an operator to act on; the others are what
	// anything that reaches the listener can cause.
	certificate bool
}

// classifyTLSFailure says why a handshake failed, from the error that the handshake returned.
func classifyTLSFailure(err error) tlsFailure {
	var invalid x509.CertificateInvalidError
	var unknown x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var record tls.RecordHeaderError
	var operation *net.OpError
	var network net.Error
	switch {
	case errors.As(err, &invalid):
		if invalid.Reason == x509.Expired {
			return tlsFailure{reason: "certificate expired or not yet valid", certificate: true}
		}
		return tlsFailure{reason: "certificate not valid for this use", certificate: true}
	case errors.As(err, &unknown):
		return tlsFailure{reason: "certificate signed by an unknown authority", certificate: true}
	case errors.As(err, &hostname):
		return tlsFailure{reason: "certificate does not match the host name", certificate: true}
	case errors.As(err, &record):
		return tlsFailure{reason: "peer did not speak tls"}
	case errors.As(err, &operation) && operation.Op == "remote error":
		return tlsFailure{reason: remoteAlertReason(operation), certificate: true}
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &network) && network.Timeout():
		return tlsFailure{reason: "handshake timed out"}
	case errors.Is(err, context.Canceled):
		return tlsFailure{reason: "handshake canceled"}
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, net.ErrClosed):
		return tlsFailure{reason: "connection closed during the handshake"}
	}
	return tlsFailure{reason: "handshake failed"}
}

// remoteAlertReason phrases the alert that the peer ended the handshake with. The alert is
// one of a fixed table of the TLS library, and not text of the peer's.
func remoteAlertReason(err *net.OpError) string {
	alert := strings.TrimPrefix(err.Err.Error(), "tls: ")
	if len(alert) == 0 || len(alert) > 64 {
		return "peer rejected the handshake"
	}
	for _, r := range alert {
		if r != ' ' && r != '(' && r != ')' && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return "peer rejected the handshake"
		}
	}
	return "peer rejected the handshake: " + alert
}
