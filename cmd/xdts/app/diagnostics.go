package app

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"xdts.io/mysql/internal/config"
)

// diagnosticsServer serves the Go runtime profiles on a listener of its own. The
// profiles expose goroutine stacks and allocation sites, can be requested over and
// over, and carry no authentication, so they are opt-in through
// spec.manager.pprofListen, limited to loopback addresses and never share the
// console port.
type diagnosticsServer struct {
	listener net.Listener
	server   *http.Server
}

// Serve answers profiling requests until Close.
func (d *diagnosticsServer) Serve() {
	slog.Info("pprof listening", slog.String("address", d.listener.Addr().String()))
	if err := d.server.Serve(d.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("pprof listener stopped", slog.Any("error", err))
	}
}

// Close stops the listener and drops requests that are still being answered.
func (d *diagnosticsServer) Close() {
	_ = d.server.Close()
	_ = d.listener.Close()
}

// newDiagnosticsHandler registers the profiling endpoints on a private mux. The
// package-level registration of net/http/pprof on http.DefaultServeMux is not
// used, since any package in the process can add routes to that mux.
func newDiagnosticsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

// openDiagnostics binds the profiling listener. An empty address disables
// profiling and returns a nil server. The address is validated here as well as
// when the configuration is loaded, because this is where the socket is opened.
func openDiagnostics(address string) (*diagnosticsServer, error) {
	if err := config.ValidatePprofListen(address); err != nil {
		return nil, fmt.Errorf("spec.manager.pprofListen: %w", err)
	}
	if address == "" {
		return nil, nil
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("pprof listener failed: %w", err)
	}
	// The CPU profile and trace handlers extend the write deadline by the duration
	// the caller asks for, so a write timeout does not cut them off.
	return &diagnosticsServer{listener: listener, server: &http.Server{
		Handler: newDiagnosticsHandler(), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second,
	}}, nil
}
