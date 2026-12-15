package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/daemon"
	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/metrics"
	"github.com/coreaiutils/mcp-gateway/internal/sandbox"
	"github.com/coreaiutils/mcp-gateway/internal/server"
)

// ServeCmd runs mcpgw over stdio, Unix domain socket, or Streamable HTTP.
type ServeCmd struct {
	Manifest    string `short:"m" help:"Path to gateway_manifest.yaml (or 'mock' for built-in self-test manifest)."`
	Transport   string `short:"t" default:"stdio" enum:"stdio,http,uds" help:"Transport mode: stdio, http, or uds."`
	Listen      string `default:"127.0.0.1:7337" help:"HTTP listen address for --transport http (serves /mcp, /healthz, /metrics)."`
	Socket      string `help:"Unix domain socket path for --transport uds (defaults to manifest gateway.daemon_socket or ~/.mcp_gateway/daemon.sock)."`
	BearerToken string `env:"MCPGW_BEARER_TOKEN" help:"Optional bearer token protecting HTTP /mcp and /metrics endpoints."`
	Watch       bool   `help:"Hot-reload manifest on file changes without dropping active sessions."`
	ReadOnly    bool   `help:"Enforce global read-only mode (blocks all non-dry-run mutating tool calls)."`
}

func (c *ServeCmd) Run(app *AppContext) error {
	baseCtx := app.Ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	shutdownMetrics, err := metrics.Init(baseCtx)
	if err != nil {
		app.Logger.Warn("OpenTelemetry metrics initialization failed; continuing with no-op metrics", "err", err)
	} else {
		if metrics.Enabled() {
			app.Logger.Debug("OpenTelemetry metrics exporter initialized", "service", "mcpgw")
		}
		defer func() {
			flushCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
			defer cancel()
			if flushErr := shutdownMetrics(flushCtx); flushErr != nil {
				app.Logger.Warn("OpenTelemetry metrics flush failed on shutdown", "err", flushErr)
			}
		}()
	}

	m, manifestPath, err := loadManifestForCommand(c.Manifest, app.Logger)
	if err != nil {
		return err
	}

	readOnly := c.ReadOnly || m.Policy.ReadOnly
	gw, err := sandbox.NewGateway(
		app.Ctx,
		m,
		sandbox.WithLogger(app.Logger),
		sandbox.WithGlobalReadOnly(readOnly),
	)
	if err != nil {
		return fmt.Errorf("init sandbox gateway: %w", err)
	}
	defer func() {
		if closeErr := gw.Close(); closeErr != nil {
			app.Logger.Warn("gateway close error", "err", closeErr)
		}
	}()

	mcpSrv := server.New(gw, server.WithLogger(app.Logger))

	// Optional hot-reload manifest watcher.
	if c.Watch {
		if manifestPath == "" {
			app.Logger.Warn("--watch enabled without a file-backed manifest; ignoring watcher")
		} else {
			watcher, watchErr := manifest.NewWatcher(manifestPath, func(next *manifest.Manifest) {
				reloadCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := gw.ReloadManifest(reloadCtx, next); err != nil {
					app.Logger.Warn("manifest hot-reload failed", "path", manifestPath, "err", err)
					return
				}
				mcpSrv.Refresh(reloadCtx)
				app.Logger.Info("gateway reloaded from manifest", "path", manifestPath)
			}, manifest.WithLogger(app.Logger))
			if watchErr != nil {
				return fmt.Errorf("start manifest watcher: %w", watchErr)
			}
			watcher.Start(app.Ctx)
			defer func() { _ = watcher.Close() }()
		}
	}

	switch strings.ToLower(strings.TrimSpace(c.Transport)) {
	case "stdio":
		app.Logger.Debug("serving MCP over stdio", "manifest", manifestPath, "read_only", readOnly)
		if err := mcpSrv.ServeStdio(app.Ctx); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		return nil

	case "uds":
		sockPath := strings.TrimSpace(c.Socket)
		if sockPath == "" {
			sockPath = strings.TrimSpace(m.Gateway.DaemonSocket)
		}
		if sockPath == "" {
			sockPath = daemon.DefaultSocketPath
		}
		d, err := daemon.New(mcpSrv, daemon.Config{
			SocketPath:  sockPath,
			BearerToken: c.BearerToken,
			Logger:      app.Logger,
		})
		if err != nil {
			return err
		}
		return d.Run(app.Ctx)

	case "http":
		listen := strings.TrimSpace(c.Listen)
		if listen == "" {
			listen = daemon.DefaultHTTPListen
		}
		cfg := daemon.Config{
			HTTPListen:  listen,
			BearerToken: c.BearerToken,
			Logger:      app.Logger,
		}
		if sock := strings.TrimSpace(c.Socket); sock != "" {
			cfg.SocketPath = sock
		}
		d, err := daemon.New(mcpSrv, cfg)
		if err != nil {
			return err
		}
		app.Logger.Info("mcpgw HTTP endpoints ready", "mcp", "http://"+listen+"/mcp", "healthz", "http://"+listen+"/healthz", "metrics", "http://"+listen+"/metrics", "pid", os.Getpid())
		return d.Run(app.Ctx)

	default:
		return fmt.Errorf("unsupported transport %q (expected stdio, http, or uds)", c.Transport)
	}
}
