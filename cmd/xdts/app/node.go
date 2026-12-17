package app

import (
	"context"
	"errors"
	"log/slog"

	"github.com/spf13/cobra"

	appconfig "xdts.io/mysql/cmd/xdts/app/config"
	"xdts.io/mysql/cmd/xdts/app/options"
	"xdts.io/mysql/internal/node"
	"xdts.io/mysql/internal/store"
)

func (a *Application) newNodeCommand() *cobra.Command {
	opts := options.NewNodeOptions(a.loadConfig)
	command := &cobra.Command{
		Use: "node", Short: "Run the node service", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := opts.Config()
			if err != nil {
				return &serviceError{cause: err, role: "node", bootstrap: true}
			}
			if err := a.runNode(cmd.Context(), cfg.Complete()); err != nil {
				if _, ok := errors.AsType[*serviceError](err); ok {
					return err
				}
				return &serviceError{cause: err, role: "node"}
			}
			return nil
		},
	}
	opts.AddFlags(command.Flags())
	return command
}

type nodeService struct{}

// Run prepares node dependencies and closes them after its owner stops.
func (s *nodeService) Run(ctx context.Context, completed appconfig.CompletedConfig) (result error) {
	cfg, err := completed.BootstrapConfig()
	if err != nil {
		return err
	}
	// Restore or enroll credentials before opening the transport and node storage.
	transport, err := cfg.TransportConfig().Bootstrap(ctx)
	if err != nil {
		return err
	}
	cfg.Node.MessageKey = transport.Token
	// The certificates are checked before anything is opened or created, as the Manager does: a
	// node that cannot present them cannot start, and leaves no storage behind.
	if err := transport.ValidateTLS(); err != nil {
		return err
	}
	runtime := &serviceRuntime{role: "node"}
	if err := runtime.OpenLogging(cfg.Log); err != nil {
		return err
	}
	defer runtime.Finish(&result)
	stopWatch, err := cfg.WatchLevel(runtime.output.setLevel)
	if err != nil {
		return err
	}
	defer stopWatch()
	storage, err := store.NewSQLite(cfg.Node.GetStorage().GetPath())
	if err != nil {
		return err
	}
	defer storage.Close()
	bus, err := runtime.OpenTransport(cfg)
	if err != nil {
		return err
	}
	defer bus.Close()
	worker, err := node.New(cfg.Node, storage, bus)
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(runtime.output.Handler(worker.LogWriter(), slog.String("role", "node"), slog.String("node_id", cfg.Node.GetId()))))
	slog.Info("node starting", slog.String("node_id", cfg.Node.GetId()), slog.String("version", version))
	return worker.Run(ctx)
}
