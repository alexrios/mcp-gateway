package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/bench"
	"github.com/coreaiutils/mcp-gateway/internal/daemon"
	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/server"
)

// BenchCmd runs empirical Code-Mode benchmarks comparing classic O(T) MCP schemas/startup/RPCs
// against mcpgw's O(1) 2-tool surface, persistent pool, ResponseCache, Context Firewall, and mcp.parallel.
type BenchCmd struct {
	Manifest       string        `short:"m" help:"Path to gateway_manifest.yaml (or 'mock' for built-in manifest)."`
	JSON           string        `name:"json" help:"Write full JSON benchmark report to this file path (use '-' for stdout JSON only)."`
	SkipLive       bool          `name:"skip-live" help:"Skip probing live upstream MCP servers (hermetic local benchmark only)."`
	Timeout        time.Duration `default:"10s" help:"Per-server timeout when probing live upstream servers."`
	WarmIterations int           `name:"warm-iterations" default:"10" help:"Number of warm ResponseCache hit iterations."`
	ColdIterations int           `name:"cold-iterations" default:"3" help:"Number of cold gateway startup measurements."`
}

func (c *BenchCmd) Run(app *AppContext) error {
	opts := bench.Options{
		GatewayVersion: server.ServerVersion,
		ProbeTimeout:   c.Timeout,
		SkipLive:       c.SkipLive,
		WarmIterations: c.WarmIterations,
		ColdIterations: c.ColdIterations,
	}

	trimmed := strings.TrimSpace(c.Manifest)
	switch {
	case strings.EqualFold(trimmed, "mock"):
		opts.Manifest = manifest.DefaultManifest()
	case trimmed != "":
		expanded, err := daemon.ExpandPath(trimmed)
		if err != nil {
			return fmt.Errorf("expand manifest path %q: %w", trimmed, err)
		}
		opts.ManifestPath = expanded
	default:
		if defPath, err := defaultManifestPath(); err == nil {
			if _, statErr := os.Stat(defPath); statErr == nil {
				opts.ManifestPath = defPath
			}
		}
	}

	report, err := bench.Run(app.Ctx, opts)
	if err != nil {
		return fmt.Errorf("run benchmark: %w", err)
	}

	jsonOut := strings.TrimSpace(c.JSON)
	if jsonOut == "-" {
		raw, err := report.FormatJSON()
		if err != nil {
			return fmt.Errorf("format benchmark JSON: %w", err)
		}
		_, err = os.Stdout.Write(append(raw, '\n'))
		return err
	}

	fmt.Print(report.FormatMarkdown())

	if jsonOut != "" {
		outPath, err := daemon.ExpandPath(jsonOut)
		if err != nil {
			return fmt.Errorf("expand json output path %q: %w", jsonOut, err)
		}
		raw, err := report.FormatJSON()
		if err != nil {
			return fmt.Errorf("format benchmark JSON: %w", err)
		}
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			return fmt.Errorf("create json output directory: %w", err)
		}
		if err := os.WriteFile(outPath, append(raw, '\n'), 0o644); err != nil {
			return fmt.Errorf("write benchmark JSON to %q: %w", outPath, err)
		}
		fmt.Fprintf(os.Stderr, "Wrote benchmark JSON report to %s\n", outPath)
	}

	return nil
}
