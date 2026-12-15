package main

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/daemon"
	"github.com/coreaiutils/mcp-gateway/internal/discover"
	"github.com/coreaiutils/mcp-gateway/internal/manifest"
)

// InitCmd discovers MCP servers from local client configs, probes them, and writes a manifest.
type InitCmd struct {
	From    []string      `default:"claude,codex,cursor,project" help:"Comma-separated client config sources to scan (claude, codex, cursor, project)."`
	Out     string        `short:"o" default:"~/.mcp_gateway/gateway_manifest.yaml" help:"Output manifest YAML path."`
	NoProbe bool          `name:"no-probe" help:"Skip live MCP tools/list & resources/list probing."`
	Timeout time.Duration `default:"10s" help:"Per-server timeout when probing live MCP servers."`
}

func (c *InitCmd) Run(app *AppContext) error {
	cwd, _ := os.Getwd()
	sources := splitCSV(c.From)

	discovered, err := discover.DiscoverConfigs(discover.DiscoverOptions{
		ProjectDir: cwd,
		Sources:    sources,
	})
	if err != nil {
		return fmt.Errorf("discover configs: %w", err)
	}

	var probed map[string]*discover.ProbedServer
	if !c.NoProbe && len(discovered.Servers) > 0 {
		app.Logger.Info("probing discovered MCP servers", "count", len(discovered.Servers), "timeout", c.Timeout)
		probed = discover.ProbeServers(app.Ctx, discovered.UpstreamMap(), c.Timeout)
	}

	m := discover.BuildManifest(discovered, probed)

	outPath, err := daemon.ExpandPath(c.Out)
	if err != nil {
		return fmt.Errorf("expand output path: %w", err)
	}
	if err := manifest.Save(outPath, m); err != nil {
		return fmt.Errorf("save manifest %q: %w", outPath, err)
	}

	fmt.Printf("Initialized mcpgw manifest: %s\n", outPath)
	fmt.Printf("  Sources scanned : %d (%s)\n", len(discovered.SourcesScanned), strings.Join(discovered.SourcesScanned, ", "))
	fmt.Printf("  Upstream servers: %d\n", len(m.UpstreamServers))

	var sanitized []string
	for name, ds := range discovered.Servers {
		for _, k := range ds.SanitizedEnvKeys {
			sanitized = append(sanitized, fmt.Sprintf("%s:%s", name, k))
		}
	}
	sort.Strings(sanitized)
	if len(sanitized) > 0 {
		fmt.Printf("  Sanitized secrets replaced with ${VAR}: %s\n", strings.Join(sanitized, ", "))
	}

	if len(probed) > 0 {
		names := make([]string, 0, len(probed))
		for name := range probed {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			ps := probed[name]
			if ps.Error != "" {
				fmt.Printf("  [probe warn] %s: %s\n", name, ps.Error)
			} else {
				fmt.Printf("  [probed]     %s: %d tools, %d resources (%s)\n", name, len(ps.Tools), len(ps.Resources), ps.Duration.Round(time.Millisecond))
			}
		}
	}

	for _, w := range discovered.Warnings {
		fmt.Printf("  [warn] %s\n", w)
	}
	return nil
}
