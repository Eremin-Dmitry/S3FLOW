package app

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
	"github.com/Eremin-Dmitry/s3flow/internal/config"
	"github.com/Eremin-Dmitry/s3flow/internal/metrics"
	"github.com/Eremin-Dmitry/s3flow/internal/session"
	"github.com/Eremin-Dmitry/s3flow/internal/storage/sqlite"
)

func runMetricsCommand(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	logger *slog.Logger,
	cfg config.Config,
	store *sqlite.Store,
	info build.Info,
) error {
	if len(args) == 0 || args[0] != "serve" {
		return usageError("usage: s3flow metrics serve [--listen ADDRESS]")
	}
	flags := flag.NewFlagSet("metrics serve", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	listen := flags.String("listen", cfg.MetricsListen, "metrics listen address")
	if err := flags.Parse(args[1:]); err != nil || len(flags.Args()) != 0 {
		return usageError("usage: s3flow metrics serve [--listen ADDRESS]")
	}
	serverConfig := cfg
	serverConfig.MetricsListen = *listen
	if err := serverConfig.Validate(); err != nil {
		return usageError("invalid metrics configuration: %v", err)
	}
	registry, err := session.NewRegistry(cfg.StateDir)
	if err != nil {
		return err
	}
	service, err := metrics.New(store, registry, info, logger)
	if err != nil {
		return err
	}
	logger.Info("starting metrics server", "listen", serverConfig.MetricsListen)
	return service.Serve(ctx, serverConfig.MetricsListen, func(address net.Addr) {
		_, _ = fmt.Fprintf(stdout, "metrics: http://%s/metrics\n", address.String())
		_, _ = fmt.Fprintf(stdout, "health:  http://%s/healthz\n", address.String())
	})
}
