package app

import (
	"log/slog"

	"xdts.io/mysql/internal/config"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/internal/transport/p2p"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
)

// serviceRuntime owns process logging. Role-specific services own storage,
// workers and HTTP; they close those dependencies before finishing this runtime.
type serviceRuntime struct {
	role           string
	output         *logOutput
	previousLogger *slog.Logger
}

// OpenLogging attaches the configured output after capturing file startup logs.
func (r *serviceRuntime) OpenLogging(cfg *corev1alpha1.LogConfiguration) error {
	capture, err := newStartupLogCapture(cfg)
	if err != nil {
		return err
	}
	r.previousLogger = slog.Default()
	slog.SetDefault(slog.New(capture.Handler(slog.String("role", r.role))))
	output, err := newLogOutput(cfg)
	if err != nil {
		slog.SetDefault(r.previousLogger)
		return err
	}
	if err := capture.Attach(output); err != nil {
		slog.SetDefault(r.previousLogger)
		_ = output.Close()
		return err
	}
	r.output = output
	slog.SetDefault(slog.New(output.Handler(nil, slog.String("role", r.role))))
	return nil
}

// OpenTransport starts the role's direct peer listener and private inbox.
func (r *serviceRuntime) OpenTransport(cfg *config.Config) (transport.Bus, error) {
	if r.role == "manager" {
		return p2p.NewManager(cfg.TransportConfig(), cfg.Manager.GetSchemaDSN())
	}
	return p2p.NewNode(cfg.TransportConfig())
}

// Finish reports the service result and releases its process logging output.
func (r *serviceRuntime) Finish(result *error) {
	if *result != nil {
		slog.Error("service stopped with error", slog.String("role", r.role), slog.Any("error", *result))
		if r.output.toFile() {
			// With a log file the process writes nothing to its console, which is where the person who
			// started it, or the service manager that did, looks first: the failure that ended the
			// process is written there as well.
			r.previousLogger.Error("service stopped with error", slog.String("role", r.role), slog.Any("error", *result))
		}
		*result = &serviceError{cause: *result, role: r.role, reported: true}
	}
	slog.SetDefault(r.previousLogger)
	_ = r.output.Close()
}
