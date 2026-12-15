package main

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/daemon"
	"github.com/coreaiutils/mcp-gateway/internal/discover"
	"github.com/coreaiutils/mcp-gateway/internal/manifest"
)

// SyncCmd non-destructively merges newly discovered servers/tables/actions into an existing manifest.
type SyncCmd struct {
	Manifest string        `short:"m" default:"~/.mcp_gateway/gateway_manifest.yaml" help:"Existing manifest YAML path to update."`
	From     []string      `default:"claude,codex,cursor,project" help:"Comma-separated client config sources to scan."`
	NoProbe  bool          `name:"no-probe" help:"Skip live MCP server probing."`
	Timeout  time.Duration `default:"10s" help:"Per-server timeout when probing live MCP servers."`
	DryRun   bool          `name:"dry-run" help:"Preview diff without modifying the manifest on disk."`
}

func (c *SyncCmd) Run(app *AppContext) error {
	manifestPath, err := daemon.ExpandPath(c.Manifest)
	if err != nil {
		return fmt.Errorf("expand manifest path: %w", err)
	}
	existing, err := manifest.Load(manifestPath)
	if err != nil {
		return fmt.Errorf("load existing manifest %q: %w", manifestPath, err)
	}

	cwd, _ := os.Getwd()
	discovered, err := discover.DiscoverConfigs(discover.DiscoverOptions{
		ProjectDir: cwd,
		Sources:    splitCSV(c.From),
	})
	if err != nil {
		return fmt.Errorf("discover configs: %w", err)
	}

	var probed map[string]*discover.ProbedServer
	if !c.NoProbe && len(discovered.Servers) > 0 {
		probed = discover.ProbeServers(app.Ctx, discovered.UpstreamMap(), c.Timeout)
	}

	incoming := discover.BuildManifest(discovered, probed)
	merged, diff := discover.MergeManifest(existing, incoming)

	fmt.Printf("Sync diff for %s:\n", manifestPath)
	fmt.Printf("  Servers : +%d added (%s), %d kept, %d orphaned\n",
		len(diff.AddedServers), formatListOrNone(diff.AddedServers), len(diff.KeptServers), len(diff.OrphanedServers))

	if len(diff.OrphanedServers) > 0 {
		fmt.Printf("  Orphaned servers preserved: %s\n", strings.Join(diff.OrphanedServers, ", "))
	}

	if c.DryRun {
		fmt.Println("Dry run: manifest not modified.")
		return nil
	}
	if !diff.HasChanges() {
		fmt.Println("Manifest is already up to date.")
		return nil
	}
	if err := manifest.Save(manifestPath, merged); err != nil {
		return fmt.Errorf("save synced manifest: %w", err)
	}
	fmt.Printf("Updated %s successfully.\n", manifestPath)
	return nil
}

func formatListOrNone(items []string) string {
	if len(items) == 0 {
		return "none"
	}
	return strings.Join(items, ", ")
}
