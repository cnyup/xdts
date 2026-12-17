package app

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// consoleTLSConfig loads the certificate chain and key that make the console port
// serve HTTPS, or returns nil when none is configured and the console is served
// over plain HTTP. The pair is read once; a renewed certificate takes effect
// when the Manager restarts. A certificate outside its validity period is
// refused here, because every browser would refuse it later.
func consoleTLSConfig(manager *corev1alpha1.ManagerBootstrap, now time.Time) (*tls.Config, error) {
	certFile, keyFile := manager.GetTlsCertFile(), manager.GetTlsKeyFile()
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, errors.New("spec.manager.tlsCertFile and spec.manager.tlsKeyFile must be set together")
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load console TLS certificate and key: %w", err)
	}
	leaf := pair.Leaf
	if leaf == nil {
		if leaf, err = x509.ParseCertificate(pair.Certificate[0]); err != nil {
			return nil, fmt.Errorf("parse console TLS certificate: %w", err)
		}
	}
	if now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return nil, errors.New("console TLS certificate is outside its validity period")
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}}, nil
}

// serveConsole runs the console server over TLS when it has a TLS configuration
// and over plain HTTP otherwise.
func serveConsole(server *http.Server, listener net.Listener) error {
	if server.TLSConfig != nil {
		return server.ServeTLS(listener, "", "")
	}
	return server.Serve(listener)
}

// warnPlainConsole reports a console that is served over plain HTTP on an address
// other machines can reach. Login passwords, session cookies and the node
// deployment packages, which carry private keys and tokens, then cross the
// network readable. A TLS-terminating proxy in front of the console cannot be
// detected here, so the warning says what to check rather than that it is wrong.
func warnPlainConsole(address net.Addr) {
	if tcp, ok := address.(*net.TCPAddr); ok && tcp.IP.IsLoopback() {
		return
	}
	slog.Warn("console served over plain http",
		slog.String("address", address.String()),
		slog.String("hint", "set spec.manager.tlsCertFile and spec.manager.tlsKeyFile, or terminate TLS in front of the console and bind it to a loopback or private address"))
}
