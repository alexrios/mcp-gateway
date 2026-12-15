package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/telemetry"
)

// StatsCmd prints accumulated JSONL telemetry savings, cache hit counts, blob offloads, and latency percentiles.
type StatsCmd struct {
	Path  string `aliases:"db" default:"~/.mcp_gateway/telemetry.jsonl" help:"Path to telemetry JSONL log file."`
	Since string `default:"24h" help:"Time window to aggregate (e.g. 24h, 7d, 30d, all)."`
	JSON  bool   `help:"Emit machine-readable JSON output."`
}

func (c *StatsCmd) Run(app *AppContext) error {
	since, err := parseSinceWindow(c.Since)
	if err != nil {
		return err
	}

	telPath := strings.TrimSpace(c.Path)
	if telPath == "" {
		telPath = manifest.DefaultTelemetryPath
	}
	store, err := telemetry.Open(telPath)
	if err != nil {
		return fmt.Errorf("open telemetry store %q: %w", telPath, err)
	}
	defer store.Close()

	summary, err := store.Summary(app.Ctx, since)
	if err != nil {
		return fmt.Errorf("query telemetry summary: %w", err)
	}

	if c.JSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(summary)
	}

	fmt.Printf("mcpgw telemetry stats (window: %s)\n", c.Since)
	fmt.Println("==================================")
	fmt.Printf("  Total tool calls     : %d (errors: %d)\n", summary.TotalCalls, summary.ErrorCount)
	fmt.Printf("  Upstream RPCs        : %d\n", summary.TotalUpstreamRPCs)
	fmt.Printf("  ResponseCache hits   : %d\n", summary.CacheHits)
	fmt.Printf("  Blob offloads        : %d\n", summary.BlobOffloads)
	fmt.Printf("  Schema tokens saved  : %d (%.1f%%; classic=%d vs gateway=%d)\n",
		summary.TokensSaved, summary.TokensSavedPct, summary.TotalClassicSchemaTokens, summary.TotalGatewaySchemaTokens)
	fmt.Printf("  Wall latency (ms)    : P50=%.2f  P95=%.2f  Avg=%.2f\n",
		summary.P50WallMS, summary.P95WallMS, summary.AvgWallMS)

	if len(summary.CallsByTool) > 0 {
		tools := make([]string, 0, len(summary.CallsByTool))
		for k := range summary.CallsByTool {
			tools = append(tools, k)
		}
		sort.Strings(tools)
		fmt.Println("  Calls by tool:")
		for _, k := range tools {
			fmt.Printf("    %-18s : %d\n", k, summary.CallsByTool[k])
		}
	}
	return nil
}

func parseSinceWindow(raw string) (time.Time, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" || s == "all" {
		return time.Time{}, nil
	}
	if strings.HasSuffix(s, "d") {
		daysStr := strings.TrimSuffix(s, "d")
		days, err := strconv.Atoi(daysStr)
		if err != nil || days <= 0 {
			return time.Time{}, fmt.Errorf("invalid --since value %q", raw)
		}
		return time.Now().UTC().Add(-time.Duration(days) * 24 * time.Hour), nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return time.Time{}, fmt.Errorf("invalid --since value %q (expected 24h, 7d, all, or Go duration)", raw)
	}
	return time.Now().UTC().Add(-d), nil
}
