package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/xmapst/xslog"

	bootstrapconfig "xdts.io/mysql/internal/config"
)

// Run owns process signals and bootstrap logging until the command has stopped.
// Its deferred cleanup finishes before main exits the process.
func (a *Application) Run() int {
	previousLogger := slog.Default()
	slog.SetDefault(slog.New(xslog.NewHandler(xslog.WithLevel(slog.LevelInfo), xslog.WithTemplate(bootstrapconfig.LogTpl))))
	defer slog.SetDefault(previousLogger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// NotifyContext keeps the signals to itself until stop is called, so after the
	// first one every further Ctrl-C or SIGTERM would be swallowed and a shutdown
	// that got stuck could only be ended with SIGKILL. Handing the signals back to
	// the default behavior as soon as the first one arrives lets the second end it.
	context.AfterFunc(ctx, stop)
	return a.Execute(ctx, os.Args[1:], os.Stdout, os.Stderr)
}

// Execute runs an independent command tree using caller-owned context and IO.
// Usage failures return 2; configuration and service failures return 1.
func (a *Application) Execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	command := a.NewCommand()
	command.SetArgs(append([]string{}, args...))
	command.SetOut(stdout)
	command.SetErr(stderr)
	err := command.ExecuteContext(ctx)
	if err != nil {
		if failure, ok := errors.AsType[*serviceError](err); ok {
			if failure.bootstrap {
				slog.Error("bootstrap configuration rejected", slog.Any("error", failure.cause))
			} else if !failure.reported {
				slog.Error("service stopped with error", slog.String("role", failure.role), slog.Any("error", failure.cause))
			}
		} else {
			_, _ = fmt.Fprintln(stderr, err)
			_, _ = fmt.Fprint(stderr, command.UsageString())
		}
	}
	return a.commandExitCode(err)
}
