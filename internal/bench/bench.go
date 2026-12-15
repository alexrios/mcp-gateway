package bench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/coreaiutils/mcp-gateway/internal/discover"
	"github.com/coreaiutils/mcp-gateway/internal/index"
	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/sandbox"
	"github.com/coreaiutils/mcp-gateway/internal/upstream"
)

const (
	// DefaultGatewayVersion is embedded in benchmark reports when Options.GatewayVersion is empty.
	DefaultGatewayVersion = "0.1.0"
	// DefaultProbeTimeout is the default per-server timeout for live upstream probing and RPC calls.
	DefaultProbeTimeout = 10 * time.Second
	// DefaultWarmIterations is the default number of warm cache/session iterations measured.
	DefaultWarmIterations = 10
	// DefaultColdIterations is the default number of cold gateway startups averaged.
	DefaultColdIterations = 3
	// DefaultPrefillTokPerSec is the default modeled LLM prompt prefill throughput (tokens/sec).
	DefaultPrefillTokPerSec = 25000.0
	// DefaultBaseTurnSec is the default modeled LLM per-turn inference latency excluding schema prefill.
	DefaultBaseTurnSec = 1.8

	// SessionQueryCount is the canonical number of operations in the end-to-end session benchmark.
	SessionQueryCount = 18
	// GatewayConsolidatedTurns is the modeled number of LLM turns required for the 18-operation session
	// when Code-Mode execute() chains multiple tool calls, mcp.parallel(), and JS filtering per turn.
	GatewayConsolidatedTurns = 4
	// DefaultAvgBytesPerTool is the empirical workstation baseline (~306 tokens/tool * 4 bytes/token)
	// used for the 100/300/500 scaling curve when no live servers were probed.
	DefaultAvgBytesPerTool = 1224.0

	parallelBenchSimulatedDelay = 25 * time.Millisecond
)

var scalingToolCounts = []int{100, 300, 500}

var preferredReadOnlyTools = []string{
	"list_operations",
	"list_secrets",
	"job_list",
	"list_jobs",
	"list_projects",
	"get_scene_info",
	"list_models",
	"health",
	"status",
	"ping",
}

var forbiddenToolSubstrings = []string{
	"delete", "remove", "drop", "destroy", "purge", "wipe", "clear", "reset",
	"create", "add", "insert", "new", "make", "init",
	"update", "edit", "modify", "patch", "put", "post", "set", "write", "save",
	"send", "publish", "notify", "push", "commit", "merge", "close", "archive",
	"exec", "execute", "run", "eval", "render", "export", "import", "upload",
	"download", "install", "uninstall", "start", "stop", "kill", "restart",
	"revoke", "rotate", "assign", "cancel", "trigger", "apply", "unlock",
	"decrypt", "reveal", "copy", "move", "rename", "cut", "trim", "splice",
	"transcribe", "generate",
}

// Options configures a benchmark run executed by Run.
type Options struct {
	ManifestPath     string
	Manifest         *manifest.Manifest
	GatewayVersion   string
	ProbeTimeout     time.Duration
	SkipLive         bool
	WarmIterations   int
	ColdIterations   int
	PrefillTokPerSec float64
	BaseTurnSec      float64

	// Optional transport injection hooks for hermetic testing of live paths.
	ProbeTransportFactory discover.TransportFactory
	PoolTransportFactory  upstream.TransportFactory
}

func (o *Options) applyDefaults() {
	if strings.TrimSpace(o.GatewayVersion) == "" {
		o.GatewayVersion = DefaultGatewayVersion
	}
	if o.ProbeTimeout <= 0 {
		o.ProbeTimeout = DefaultProbeTimeout
	}
	if o.WarmIterations <= 0 {
		o.WarmIterations = DefaultWarmIterations
	}
	if o.ColdIterations <= 0 {
		o.ColdIterations = DefaultColdIterations
	}
	if o.PrefillTokPerSec <= 0 {
		o.PrefillTokPerSec = DefaultPrefillTokPerSec
	}
	if o.BaseTurnSec <= 0 {
		o.BaseTurnSec = DefaultBaseTurnSec
	}
}

// Report is the complete JSON-serializable empirical and modeled Code-Mode benchmark report.
type Report struct {
	Timestamp        time.Time              `json:"timestamp"`
	GatewayVersion   string                 `json:"gateway_version"`
	ManifestPath     string                 `json:"manifest_path,omitempty"`
	SkipLive         bool                   `json:"skip_live"`
	ServersProbed    int                    `json:"servers_probed"`
	Schema           SchemaReport           `json:"schema"`
	Startup          StartupReport          `json:"startup"`
	Execution        ExecutionReport        `json:"execution"`
	PerceivedLatency PerceivedLatencyReport `json:"perceived_latency"`
}

// ServerSchemaMetrics records the measured or mock tools/list footprint for one server.
type ServerSchemaMetrics struct {
	Server    string `json:"server"`
	Mode      string `json:"mode"` // "live" | "mock"
	ToolCount int    `json:"tool_count"`
	RawBytes  int    `json:"raw_bytes"`
	EstTokens int    `json:"est_tokens"`
	Probed    bool   `json:"probed"`
	Error     string `json:"error,omitempty"`
}

// ScalingPoint compares Classic O(T) vs Gateway O(1) tools/list footprint at a given tool count.
type ScalingPoint struct {
	ToolCount           int     `json:"tool_count"`
	ClassicBytes        int     `json:"classic_bytes"`
	ClassicTokens       int     `json:"classic_tokens"`
	Classic18TurnTokens int     `json:"classic_18_turn_tokens"`
	GatewayBytes        int     `json:"gateway_bytes"`
	GatewayTokens       int     `json:"gateway_tokens"`
	Gateway18TurnTokens int     `json:"gateway_18_turn_tokens"`
	ReductionPct        float64 `json:"reduction_pct"`
}

// SchemaReport compares classic upstream tools/list size against mcpgw's strictly O(1) 2-tool surface.
type SchemaReport struct {
	Servers             []ServerSchemaMetrics `json:"servers"`
	ClassicToolCount    int                   `json:"classic_tool_count"`
	ClassicRawBytes     int                   `json:"classic_raw_bytes"`
	Classic1TurnTokens  int                   `json:"classic_1_turn_tokens"`
	Classic18TurnTokens int                   `json:"classic_18_turn_tokens"`
	AvgBytesPerTool     float64               `json:"avg_bytes_per_tool"`
	AvgTokensPerTool    float64               `json:"avg_tokens_per_tool"`
	ScalingBasis        string                `json:"scaling_basis"`
	GatewayToolCount    int                   `json:"gateway_tool_count"`
	GatewayRawBytes     int                   `json:"gateway_raw_bytes"`
	Gateway1TurnTokens  int                   `json:"gateway_1_turn_tokens"`
	Gateway18TurnTokens int                   `json:"gateway_18_turn_tokens"`
	ReductionPct        float64               `json:"reduction_pct"`
	TokensSaved18Turns  int                   `json:"tokens_saved_18_turns"`
	ScalingCurve        []ScalingPoint        `json:"scaling_curve"`
}

// ServerStartupMetrics captures measured live initialize + tools/list latency for one server.
type ServerStartupMetrics struct {
	Server    string  `json:"server"`
	Transport string  `json:"transport"`
	Mode      string  `json:"mode"`
	StartupMS float64 `json:"startup_ms"`
	ToolCount int     `json:"tool_count"`
	Probed    bool    `json:"probed"`
	Error     string  `json:"error,omitempty"`
}

// StartupReport compares live upstream startup wall time against mcpgw's zero-spawn NewGateway startup.
type StartupReport struct {
	Servers             []ServerStartupMetrics `json:"servers"`
	SequentialSumMS     float64                `json:"sequential_sum_ms"`
	ParallelWallMS      float64                `json:"parallel_wall_ms"`
	GatewayStartupMS    float64                `json:"gateway_startup_ms"`
	GatewayStartupMinMS float64                `json:"gateway_startup_min_ms"`
	GatewayStartupMaxMS float64                `json:"gateway_startup_max_ms"`
	ColdIterations      int                    `json:"cold_iterations"`
	SpeedupVsSeq        float64                `json:"speedup_vs_sequential"`
	SpeedupVsParallel   float64                `json:"speedup_vs_parallel"`
}

// LiveToolBench records safe read-only latency and Context Firewall compression metrics for a live tool.
type LiveToolBench struct {
	Server           string  `json:"server"`
	Tool             string  `json:"tool"`
	ColdMS           float64 `json:"cold_ms"`
	WarmIterations   int     `json:"warm_iterations"`
	WarmMeanMS       float64 `json:"warm_mean_ms"`
	WarmMedianMS     float64 `json:"warm_median_ms"`
	WarmMinMS        float64 `json:"warm_min_ms"`
	WarmMaxMS        float64 `json:"warm_max_ms"`
	WarmSpeedup      float64 `json:"warm_speedup"`
	CacheHitMeanMS   float64 `json:"cache_hit_mean_ms,omitempty"`
	CacheHitMedianMS float64 `json:"cache_hit_median_ms,omitempty"`
	RawPayloadBytes  int     `json:"raw_payload_bytes"`
	FilteredBytes    int     `json:"filtered_bytes,omitempty"`
	CompressionPct   float64 `json:"compression_pct,omitempty"`
	Error            string  `json:"error,omitempty"`
}

// ContextFirewallBench proves in-sandbox JS filtering compresses a large raw upstream payload
// before it ever enters the LLM context window.
type ContextFirewallBench struct {
	RawPayloadBytes     int     `json:"raw_payload_bytes"`
	FilteredOutputBytes int     `json:"filtered_output_bytes"`
	CompressionPct      float64 `json:"compression_pct"`
	ReductionFactor     float64 `json:"reduction_factor"`
	WallMS              float64 `json:"wall_ms"`
}

// ParallelWaveBench compares mcp.parallel() vs sequential execution under deterministic latency.
type ParallelWaveBench struct {
	WaveSteps            int     `json:"wave_steps"`
	SimulatedStepDelayMS float64 `json:"simulated_step_delay_ms"`
	ParallelMS           float64 `json:"parallel_ms"`
	SequentialMS         float64 `json:"sequential_ms"`
	Speedup              float64 `json:"speedup"`
}

// OpBenchStep records telemetry for a single step in the 18-op Code-Mode gateway suite.
type OpBenchStep struct {
	Index              int      `json:"index"`
	Name               string   `json:"name"`
	Kind               string   `json:"kind"` // "search_tools" | "execute"
	WallMS             float64  `json:"wall_ms"`
	UpstreamRPCs       int      `json:"upstream_rpcs"`
	CacheHits          int      `json:"cache_hits"`
	BlobOffloads       int      `json:"blob_offloads"`
	InvalidatedServers []string `json:"invalidated_servers,omitempty"`
}

// GatewayBench holds measured metrics from the 18-op Code-Mode suite + Context Firewall + mcp.parallel.
type GatewayBench struct {
	OpCount                      int                  `json:"op_count"`
	TotalMS                      float64              `json:"total_ms"`
	WarmIterations               int                  `json:"warm_iterations"`
	WarmHitMeanMS                float64              `json:"warm_hit_mean_ms"`
	WarmHitMedianMS              float64              `json:"warm_hit_median_ms"`
	WarmHitMinMS                 float64              `json:"warm_hit_min_ms"`
	WarmHitMaxMS                 float64              `json:"warm_hit_max_ms"`
	UpstreamRPCs                 int                  `json:"upstream_rpcs"`
	CacheHits                    int                  `json:"cache_hits"`
	BlobOffloads                 int                  `json:"blob_offloads"`
	SurgicalInvalidationVerified bool                 `json:"surgical_invalidation_verified"`
	Steps                        []OpBenchStep        `json:"steps"`
	ContextFirewall              ContextFirewallBench `json:"context_firewall"`
	ParallelWave                 ParallelWaveBench    `json:"parallel_wave"`
}

// ExecutionReport combines safe read-only live tool timings with the Code-Mode gateway suite.
type ExecutionReport struct {
	LiveTools []LiveToolBench `json:"live_tools,omitempty"`
	Gateway   GatewayBench    `json:"gateway"`
}

// MeasuredLocalLatency aggregates strictly measured local timings (zero LLM modeling assumptions).
type MeasuredLocalLatency struct {
	ClassicStartupSeqMS      float64 `json:"classic_startup_seq_ms"`
	ClassicStartupParMS      float64 `json:"classic_startup_par_ms"`
	GatewayStartupMS         float64 `json:"gateway_startup_ms"`
	Gateway18OpTotalMS       float64 `json:"gateway_18_op_total_ms"`
	GatewayWarmHitMeanMS     float64 `json:"gateway_warm_hit_mean_ms"`
	GatewayWarmHitMedianMS   float64 `json:"gateway_warm_hit_median_ms"`
	LiveWarmRPCMeanMS        float64 `json:"live_warm_rpc_mean_ms,omitempty"`
	LiveCacheHitMeanMS       float64 `json:"live_cache_hit_mean_ms,omitempty"`
	ParallelWaveMS           float64 `json:"parallel_wave_ms"`
	SequentialWaveMS         float64 `json:"sequential_wave_ms"`
	ParallelWaveSpeedup      float64 `json:"parallel_wave_speedup"`
	ContextFirewallSavingPct float64 `json:"context_firewall_saving_pct"`
}

// ModeledEndToEndLatency models an 18-operation LLM session combining measured local timings
// with explicit prefill throughput and per-turn base inference latency assumptions.
type ModeledEndToEndLatency struct {
	PrefillTokPerSec            float64 `json:"prefill_tok_per_sec"`
	BaseTurnSec                 float64 `json:"base_turn_sec"`
	SessionOperations           int     `json:"session_operations"`
	ClassicTurns                int     `json:"classic_turns"`
	GatewayTurns                int     `json:"gateway_turns"`
	ClassicStartupSec           float64 `json:"classic_startup_sec"`
	ClassicPrefillSec           float64 `json:"classic_prefill_sec"`
	ClassicInferenceSec         float64 `json:"classic_inference_sec"`
	ClassicExecSec              float64 `json:"classic_exec_sec"`
	ClassicWallSec              float64 `json:"classic_wall_sec"`
	GatewayStartupSec           float64 `json:"gateway_startup_sec"`
	GatewayPrefillSec           float64 `json:"gateway_prefill_sec"`
	GatewayInferenceSec         float64 `json:"gateway_inference_sec"`
	GatewayExecSec              float64 `json:"gateway_exec_sec"`
	GatewayWallSec              float64 `json:"gateway_wall_sec"`
	SpeedupPct                  float64 `json:"speedup_pct"`
	SpeedupFactor               float64 `json:"speedup_factor"`
	GatewayEqualTurnsPrefillSec float64 `json:"gateway_equal_turns_prefill_sec"`
	GatewayEqualTurnsWallSec    float64 `json:"gateway_equal_turns_wall_sec"`
	EqualTurnsSpeedupPct        float64 `json:"equal_turns_speedup_pct"`
	MethodologyNote             string  `json:"methodology_note"`
}

// PerceivedLatencyReport separates strictly measured local timings from modeled end-to-end session latency.
type PerceivedLatencyReport struct {
	MeasuredLocal   MeasuredLocalLatency   `json:"measured_local"`
	ModeledEndToEnd ModeledEndToEndLatency `json:"modeled_end_to_end"`
}

// Run executes the complete empirical + modeled Code-Mode benchmark suite and returns a structured Report.
func Run(ctx context.Context, opts Options) (*Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	opts.applyDefaults()

	m, err := loadManifest(opts)
	if err != nil {
		return nil, err
	}

	tmpDir, err := os.MkdirTemp("", "mcpgw-bench-*")
	if err != nil {
		return nil, fmt.Errorf("bench: create temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	report := &Report{
		Timestamp:      time.Now().UTC(),
		GatewayVersion: opts.GatewayVersion,
		ManifestPath:   opts.ManifestPath,
		SkipLive:       opts.SkipLive,
	}

	// 1. Live upstream probing (initialize + tools/list) if !SkipLive and live servers exist.
	liveServers := extractLiveServers(m)
	var probedLive map[string]*discover.ProbedServer
	var parallelProbeWallMS float64
	if !opts.SkipLive && len(liveServers) > 0 {
		probeStart := time.Now()
		probedLive = discover.ProbeServersWithOptions(ctx, liveServers, discover.ProbeOptions{
			Timeout:          opts.ProbeTimeout,
			TransportFactory: opts.ProbeTransportFactory,
		})
		parallelProbeWallMS = elapsedMS(probeStart)
		for _, p := range probedLive {
			if p != nil && p.Error == "" {
				report.ServersProbed++
			}
		}
	}

	// 2. Schema footprint (Classic O(T) vs Gateway O(1) 2-tool surface + 100/300/500 scaling curve).
	schemaRep, err := buildSchemaReport(m, probedLive)
	if err != nil {
		return nil, err
	}
	report.Schema = schemaRep

	// 3. Startup latency (live sequential sum & parallel wall vs lazy zero-spawn NewGateway).
	startupRep, err := measureStartup(ctx, m, probedLive, parallelProbeWallMS, opts.ColdIterations, tmpDir)
	if err != nil {
		return nil, err
	}
	report.Startup = startupRep

	// 4. Execution benchmarks: safe read-only live tools + 18-op Code-Mode suite + Context Firewall + mcp.parallel.
	var liveBenches []LiveToolBench
	if !opts.SkipLive && len(probedLive) > 0 {
		liveBenches = benchmarkLiveReadOnlyTools(ctx, m, probedLive, opts, tmpDir)
	}

	gwBench, err := benchmarkCodeModeSuite(ctx, opts.WarmIterations, tmpDir)
	if err != nil {
		return nil, err
	}
	cfBench, err := benchmarkContextFirewall(ctx, tmpDir)
	if err != nil {
		return nil, err
	}
	gwBench.ContextFirewall = cfBench

	parBench, err := benchmarkParallelWave(ctx, tmpDir)
	if err != nil {
		return nil, err
	}
	gwBench.ParallelWave = parBench

	report.Execution = ExecutionReport{
		LiveTools: liveBenches,
		Gateway:   gwBench,
	}

	// 5. Perceived latency ([MEASURED LOCAL] vs [MODELED END-TO-END]).
	report.PerceivedLatency = computePerceivedLatency(report, opts)

	return report, nil
}

// FormatJSON marshals the Report as pretty-printed JSON.
func (r *Report) FormatJSON() ([]byte, error) {
	if r == nil {
		return nil, errors.New("bench: nil report")
	}
	return json.MarshalIndent(r, "", "  ")
}

// FormatMarkdown renders a GitHub-flavored Markdown report with explicit [MEASURED] and [MODELED] labels.
func (r *Report) FormatMarkdown() string {
	if r == nil {
		return ""
	}
	var b strings.Builder

	modeLabel := "live + hermetic Code-Mode suite"
	if r.SkipLive {
		modeLabel = "hermetic (--skip-live)"
	}

	b.WriteString("# `mcpgw` Code-Mode Benchmark Report\n\n")
	fmt.Fprintf(&b, "- **Timestamp:** %s\n", r.Timestamp.UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "- **Gateway Version:** `%s`\n", r.GatewayVersion)
	if r.ManifestPath != "" {
		fmt.Fprintf(&b, "- **Manifest:** `%s`\n", r.ManifestPath)
	}
	fmt.Fprintf(&b, "- **Mode:** %s\n", modeLabel)
	fmt.Fprintf(&b, "- **Live Servers Probed:** %d\n\n", r.ServersProbed)

	// Section 1: Schema Footprint
	b.WriteString("## 1. Schema Footprint — Classic $O(T)$ vs. Gateway $O(1)$ `[MEASURED]`\n\n")
	b.WriteString("| Server | Mode | Tools | Raw JSON Bytes | Est. Tokens (`chars/4`) | Status |\n")
	b.WriteString("| :--- | :--- | ---: | ---: | ---: | :--- |\n")
	for _, s := range r.Schema.Servers {
		status := "manifest/mock"
		if s.Probed {
			status = "live probed"
		}
		if s.Error != "" {
			status = "error: " + sanitizeCell(s.Error)
		}
		fmt.Fprintf(&b, "| `%s` | %s | %d | %s | %s | %s |\n",
			s.Server, s.Mode, s.ToolCount, formatInt(s.RawBytes), formatInt(s.EstTokens), status)
	}
	fmt.Fprintf(&b, "| **Classic Total (1 turn)** | — | **%d** | **%s** | **%s** | $O(T)$ per turn |\n",
		r.Schema.ClassicToolCount, formatInt(r.Schema.ClassicRawBytes), formatInt(r.Schema.Classic1TurnTokens))
	fmt.Fprintf(&b, "| **Classic Total (18 turns)** | — | **%d** | — | **%s** | $18 \\times O(T)$ |\n",
		r.Schema.ClassicToolCount, formatInt(r.Schema.Classic18TurnTokens))
	fmt.Fprintf(&b, "| **`mcpgw` Code-Mode (1 turn)** | **O(1)** | **%d** | **%s** | **%s** | `search_tools` + `execute` |\n",
		r.Schema.GatewayToolCount, formatInt(r.Schema.GatewayRawBytes), formatInt(r.Schema.Gateway1TurnTokens))
	fmt.Fprintf(&b, "| **`mcpgw` Code-Mode (18 turns)** | **O(1)** | **%d** | — | **%s** | **%.2f%% reduction** (%s tokens saved) |\n\n",
		r.Schema.GatewayToolCount, formatInt(r.Schema.Gateway18TurnTokens), r.Schema.ReductionPct, formatInt(r.Schema.TokensSaved18Turns))

	fmt.Fprintf(&b, "### Scaling Curve (`100 / 300 / 500` Tools) — Basis: `%s` (%.1f bytes / %.1f tokens per tool)\n\n",
		r.Schema.ScalingBasis, r.Schema.AvgBytesPerTool, r.Schema.AvgTokensPerTool)
	b.WriteString("| Upstream Tools ($T$) | Classic $O(T)$ (1 turn) | Classic (18 turns) | Gateway $O(1)$ (1 turn) | Gateway (18 turns) | Context Reduction |\n")
	b.WriteString("| ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, pt := range r.Schema.ScalingCurve {
		fmt.Fprintf(&b, "| %d | %s tok | %s tok | %s tok | %s tok | **%.2f%%** |\n",
			pt.ToolCount,
			formatInt(pt.ClassicTokens),
			formatInt(pt.Classic18TurnTokens),
			formatInt(pt.GatewayTokens),
			formatInt(pt.Gateway18TurnTokens),
			pt.ReductionPct,
		)
	}
	b.WriteString("\n")

	// Section 2: Startup Latency
	b.WriteString("## 2. Startup Latency `[MEASURED]`\n\n")
	if len(r.Startup.Servers) > 0 {
		b.WriteString("| Server | Transport | Mode | Tools | `initialize` + `tools/list` (ms) | Status |\n")
		b.WriteString("| :--- | :--- | :--- | ---: | ---: | :--- |\n")
		for _, s := range r.Startup.Servers {
			status := "skipped"
			if s.Probed {
				status = "ok"
			}
			if s.Error != "" {
				status = "error: " + sanitizeCell(s.Error)
			}
			fmt.Fprintf(&b, "| `%s` | %s | %s | %d | %.2f | %s |\n",
				s.Server, s.Transport, s.Mode, s.ToolCount, s.StartupMS, status)
		}
		b.WriteString("\n")
	}
	b.WriteString("| Metric | Measured Latency (ms) | Notes |\n")
	b.WriteString("| :--- | ---: | :--- |\n")
	fmt.Fprintf(&b, "| Classic Live Sequential Sum | %.2f | Sum of live `initialize` + `tools/list` |\n", r.Startup.SequentialSumMS)
	fmt.Fprintf(&b, "| Classic Live Parallel Wall | %.2f | Concurrent live probe wall time |\n", r.Startup.ParallelWallMS)
	fmt.Fprintf(&b, "| **`mcpgw` Gateway Startup (mean, %d runs)** | **%.2f** | min %.2f ms / max %.2f ms (lazy zero-spawn) |\n",
		r.Startup.ColdIterations, r.Startup.GatewayStartupMS, r.Startup.GatewayStartupMinMS, r.Startup.GatewayStartupMaxMS)
	if r.Startup.SpeedupVsSeq > 0 {
		fmt.Fprintf(&b, "| Startup Speedup vs. Sequential | **%.1fx** | `SequentialSum / GatewayStartup` |\n", r.Startup.SpeedupVsSeq)
	}
	if r.Startup.SpeedupVsParallel > 0 {
		fmt.Fprintf(&b, "| Startup Speedup vs. Parallel | **%.1fx** | `ParallelWall / GatewayStartup` |\n", r.Startup.SpeedupVsParallel)
	}
	b.WriteString("\n")

	// Section 3: Execution Benchmarks
	b.WriteString("## 3. Code-Mode Execution & Context Firewall `[MEASURED]`\n\n")
	if len(r.Execution.LiveTools) > 0 {
		b.WriteString("### 3a. Safe Read-Only Live Tool Benchmark (Cold -> Warm Persistent -> ResponseCache Hit)\n\n")
		b.WriteString("| Server | Tool | Cold RPC (ms) | Warm RPC Mean (ms) | Cache Hit Mean (ms) | Raw Bytes | Filtered Bytes | Context Saved | Status |\n")
		b.WriteString("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |\n")
		for _, lt := range r.Execution.LiveTools {
			status := "ok"
			if lt.Error != "" {
				status = "error: " + sanitizeCell(lt.Error)
			}
			cacheStr := "—"
			if lt.CacheHitMeanMS > 0 {
				cacheStr = fmt.Sprintf("%.3f", lt.CacheHitMeanMS)
			}
			filtStr := "—"
			compStr := "—"
			if lt.FilteredBytes > 0 {
				filtStr = formatInt(lt.FilteredBytes)
				compStr = fmt.Sprintf("%.1f%%", lt.CompressionPct)
			}
			fmt.Fprintf(&b, "| `%s` | `%s` | %.2f | %.2f | %s | %s | %s | %s | %s |\n",
				lt.Server, lt.Tool, lt.ColdMS, lt.WarmMeanMS, cacheStr, formatInt(lt.RawPayloadBytes), filtStr, compStr, status)
		}
		b.WriteString("\n")
	}

	gw := r.Execution.Gateway
	b.WriteString("### 3b. Code-Mode 18-Operation Suite (Discovery + Parallel + Cache + Surgical Invalidation)\n\n")
	b.WriteString("| Metric | Measured Value |\n")
	b.WriteString("| :--- | ---: |\n")
	fmt.Fprintf(&b, "| Total Operations Executed | %d |\n", gw.OpCount)
	fmt.Fprintf(&b, "| Total 18-Op Wall Time | **%.2f ms** |\n", gw.TotalMS)
	fmt.Fprintf(&b, "| Warm ResponseCache Hit Mean (%d iters) | **%.3f ms** |\n", gw.WarmIterations, gw.WarmHitMeanMS)
	fmt.Fprintf(&b, "| Warm ResponseCache Hit Median (%d iters) | **%.3f ms** |\n", gw.WarmIterations, gw.WarmHitMedianMS)
	fmt.Fprintf(&b, "| Cumulative Upstream RPCs | %d |\n", gw.UpstreamRPCs)
	fmt.Fprintf(&b, "| ResponseCache Hits | %d |\n", gw.CacheHits)
	fmt.Fprintf(&b, "| Surgical Per-Server Invalidation Verified | **%t** |\n\n", gw.SurgicalInvalidationVerified)

	cf := gw.ContextFirewall
	b.WriteString("### 3c. Context Firewall Compression Proof (`execute()` JS Filter vs Raw Response)\n\n")
	b.WriteString("| Metric | Measured Value |\n")
	b.WriteString("| :--- | ---: |\n")
	fmt.Fprintf(&b, "| Raw Upstream Response Size | %s bytes |\n", formatInt(cf.RawPayloadBytes))
	fmt.Fprintf(&b, "| Filtered `execute()` Output Size | **%s bytes** |\n", formatInt(cf.FilteredOutputBytes))
	fmt.Fprintf(&b, "| Context Bytes Eliminated | **%.2f%% (%.0fx smaller)** |\n", cf.CompressionPct, cf.ReductionFactor)
	fmt.Fprintf(&b, "| Filter Wall Time | %.2f ms |\n\n", cf.WallMS)

	pw := gw.ParallelWave
	b.WriteString("### 3d. `mcp.parallel()` Wave Concurrency vs Sequential Calls\n\n")
	b.WriteString("| Mode | Calls | Simulated Step Delay | Measured Wall (ms) | Speedup |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: |\n")
	fmt.Fprintf(&b, "| Sequential JS Calls | %d | %.0f ms | %.2f | 1.00x |\n",
		pw.WaveSteps, pw.SimulatedStepDelayMS, pw.SequentialMS)
	fmt.Fprintf(&b, "| **`mcp.parallel()` (`errgroup`)** | **%d** | %.0f ms | **%.2f** | **%.2fx** |\n\n",
		pw.WaveSteps, pw.SimulatedStepDelayMS, pw.ParallelMS, pw.Speedup)

	// Section 4: Perceived Latency
	pl := r.PerceivedLatency
	b.WriteString("## 4. Perceived Latency — `[MEASURED]` Local vs. `[MODELED]` End-to-End\n\n")
	b.WriteString("### 4a. Measured Local Timings `[MEASURED]`\n\n")
	b.WriteString("| Local Component | Measured Value |\n")
	b.WriteString("| :--- | ---: |\n")
	fmt.Fprintf(&b, "| Classic Startup (Sequential / Parallel) | %.2f ms / %.2f ms |\n",
		pl.MeasuredLocal.ClassicStartupSeqMS, pl.MeasuredLocal.ClassicStartupParMS)
	fmt.Fprintf(&b, "| `mcpgw` Gateway Startup | %.2f ms |\n", pl.MeasuredLocal.GatewayStartupMS)
	fmt.Fprintf(&b, "| Gateway 18-Op Total Local Time | %.2f ms |\n", pl.MeasuredLocal.Gateway18OpTotalMS)
	fmt.Fprintf(&b, "| Gateway Warm Cache Hit (Mean / Median) | %.3f ms / %.3f ms |\n",
		pl.MeasuredLocal.GatewayWarmHitMeanMS, pl.MeasuredLocal.GatewayWarmHitMedianMS)
	if pl.MeasuredLocal.LiveWarmRPCMeanMS > 0 {
		fmt.Fprintf(&b, "| Live Warm Persistent RPC Mean | %.2f ms |\n", pl.MeasuredLocal.LiveWarmRPCMeanMS)
	}
	if pl.MeasuredLocal.LiveCacheHitMeanMS > 0 {
		fmt.Fprintf(&b, "| Live ResponseCache Hit Mean | %.3f ms |\n", pl.MeasuredLocal.LiveCacheHitMeanMS)
	}
	fmt.Fprintf(&b, "| `mcp.parallel()` Concurrency (Parallel vs Sequential) | %.2f ms vs %.2f ms (**%.2fx**) |\n",
		pl.MeasuredLocal.ParallelWaveMS, pl.MeasuredLocal.SequentialWaveMS, pl.MeasuredLocal.ParallelWaveSpeedup)
	fmt.Fprintf(&b, "| Context Firewall Compression | **%.2f%%** bytes filtered in-sandbox |\n\n",
		pl.MeasuredLocal.ContextFirewallSavingPct)

	m2e := pl.ModeledEndToEnd
	fmt.Fprintf(&b, "### 4b. Modeled %d-Operation End-to-End Session `[MODELED]`\n\n", m2e.SessionOperations)
	fmt.Fprintf(&b, "> **Modeling Parameters:** Prefill throughput = `%.0f tok/s`, Base per-turn LLM latency = `%.2fs/turn`, Classic turns = `%d`, Code-Mode consolidated turns = `%d`.\n\n",
		m2e.PrefillTokPerSec, m2e.BaseTurnSec, m2e.ClassicTurns, m2e.GatewayTurns)
	b.WriteString("| Session Architecture | Startup (s) | Schema Prefill TTFT (s) | Base LLM Turns (s) | Execution (s) | Total Wall Time (s) | Speedup |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	fmt.Fprintf(&b, "| Classic MCP (%d turns) | %.3f | %.3f | %.3f | %.3f | **%.3f** | 1.00x (baseline) |\n",
		m2e.ClassicTurns, m2e.ClassicStartupSec, m2e.ClassicPrefillSec, m2e.ClassicInferenceSec, m2e.ClassicExecSec, m2e.ClassicWallSec)
	fmt.Fprintf(&b, "| `mcpgw` Equal-Turns Bound (%d turns) | %.3f | %.3f | %.3f | %.3f | **%.3f** | **%.1f%%** faster |\n",
		m2e.ClassicTurns, m2e.GatewayStartupSec, m2e.GatewayEqualTurnsPrefillSec, m2e.ClassicInferenceSec, m2e.GatewayExecSec, m2e.GatewayEqualTurnsWallSec, m2e.EqualTurnsSpeedupPct)
	fmt.Fprintf(&b, "| **`mcpgw` Code-Mode Consolidated (%d turns)** | **%.3f** | **%.3f** | **%.3f** | **%.3f** | **%.3f** | **%.1f%% faster (%.2fx)** |\n\n",
		m2e.GatewayTurns, m2e.GatewayStartupSec, m2e.GatewayPrefillSec, m2e.GatewayInferenceSec, m2e.GatewayExecSec, m2e.GatewayWallSec, m2e.SpeedupPct, m2e.SpeedupFactor)
	fmt.Fprintf(&b, "_%s_\n", m2e.MethodologyNote)

	return b.String()
}

// --- Manifest helpers ---

func loadManifest(opts Options) (*manifest.Manifest, error) {
	if opts.Manifest != nil {
		cp := cloneManifestForBench(opts.Manifest, "")
		cp.ApplyDefaults()
		if err := cp.Validate(); err != nil {
			return nil, fmt.Errorf("bench: invalid manifest: %w", err)
		}
		return cp, nil
	}
	if strings.TrimSpace(opts.ManifestPath) != "" {
		m, err := manifest.Load(opts.ManifestPath)
		if err != nil {
			return nil, fmt.Errorf("bench: load manifest: %w", err)
		}
		return m, nil
	}
	return manifest.DefaultManifest(), nil
}

func cloneManifestForBench(src *manifest.Manifest, tmpDir string) *manifest.Manifest {
	if src == nil {
		return nil
	}
	cp := *src
	if tmpDir != "" {
		cp.Gateway.BlobsDir = filepath.Join(tmpDir, "blobs")
		cp.Gateway.TelemetryPath = ":memory:"
		cp.Gateway.DaemonSocket = filepath.Join(tmpDir, "d.sock")
	}
	return &cp
}

func extractLiveServers(m *manifest.Manifest) map[string]manifest.UpstreamServer {
	out := make(map[string]manifest.UpstreamServer)
	if m == nil {
		return out
	}
	for name, srv := range m.UpstreamServers {
		if srv == nil {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(srv.Mode), "live") {
			out[name] = *srv
		}
	}
	return out
}

// --- Section 1: Schema footprint & O(1) scaling curve ---

func buildSchemaReport(m *manifest.Manifest, probedLive map[string]*discover.ProbedServer) (SchemaReport, error) {
	mockBackend := upstream.NewMockBackend()
	serverNames := sortedMapKeys(m.UpstreamServers)

	var (
		serversMetrics   []ServerSchemaMetrics
		classicToolCount int
		classicRawBytes  int
		liveToolCount    int
		liveRawBytes     int
	)

	for _, name := range serverNames {
		srv := m.UpstreamServers[name]
		if srv == nil {
			continue
		}
		mode := strings.ToLower(strings.TrimSpace(srv.Mode))
		if mode == "" {
			mode = "live"
		}

		metric := ServerSchemaMetrics{
			Server: name,
			Mode:   mode,
		}

		var tools []*mcp.Tool
		if p, ok := probedLive[name]; ok && p != nil {
			metric.Probed = p.Error == ""
			metric.Error = p.Error
			tools = p.Tools
		} else if mode == "mock" {
			tools = mockBackend.ListTools(name)
		}

		if len(tools) > 0 {
			rawBytes, err := marshalToolsPayloadBytes(tools)
			if err != nil {
				return SchemaReport{}, fmt.Errorf("bench: marshal tools for %q: %w", name, err)
			}
			metric.ToolCount = len(tools)
			metric.RawBytes = rawBytes
			metric.EstTokens = estimateTokens(rawBytes)
			classicToolCount += metric.ToolCount
			classicRawBytes += metric.RawBytes
			if metric.Probed {
				liveToolCount += metric.ToolCount
				liveRawBytes += metric.RawBytes
			}
		}

		serversMetrics = append(serversMetrics, metric)
	}

	gwTools := buildCodeModeGatewayTools()
	gwBytes, err := marshalToolsPayloadBytes(gwTools)
	if err != nil {
		return SchemaReport{}, fmt.Errorf("bench: marshal gateway tools: %w", err)
	}
	gwTokens := estimateTokens(gwBytes)
	gw18 := gwTokens * SessionQueryCount

	classic1 := estimateTokens(classicRawBytes)
	classic18 := classic1 * SessionQueryCount

	var reductionPct float64
	if classic1 > 0 {
		reductionPct = (1.0 - float64(gwTokens)/float64(classic1)) * 100.0
	}

	avgBytesPerTool := DefaultAvgBytesPerTool
	scalingBasis := "empirical_baseline_306_tok_per_tool"
	if liveToolCount > 0 && liveRawBytes > 0 {
		avgBytesPerTool = float64(liveRawBytes) / float64(liveToolCount)
		scalingBasis = "measured_live_avg"
	}
	avgTokensPerTool := avgBytesPerTool / 4.0

	curve := make([]ScalingPoint, 0, len(scalingToolCounts))
	for _, tc := range scalingToolCounts {
		cBytes := int(math.Round(float64(tc) * avgBytesPerTool))
		cTok := estimateTokens(cBytes)
		c18 := cTok * SessionQueryCount
		red := 0.0
		if cTok > 0 {
			red = (1.0 - float64(gwTokens)/float64(cTok)) * 100.0
		}
		curve = append(curve, ScalingPoint{
			ToolCount:           tc,
			ClassicBytes:        cBytes,
			ClassicTokens:       cTok,
			Classic18TurnTokens: c18,
			GatewayBytes:        gwBytes,
			GatewayTokens:       gwTokens,
			Gateway18TurnTokens: gw18,
			ReductionPct:        round2(red),
		})
	}

	return SchemaReport{
		Servers:             serversMetrics,
		ClassicToolCount:    classicToolCount,
		ClassicRawBytes:     classicRawBytes,
		Classic1TurnTokens:  classic1,
		Classic18TurnTokens: classic18,
		AvgBytesPerTool:     round2(avgBytesPerTool),
		AvgTokensPerTool:    round2(avgTokensPerTool),
		ScalingBasis:        scalingBasis,
		GatewayToolCount:    len(gwTools),
		GatewayRawBytes:     gwBytes,
		Gateway1TurnTokens:  gwTokens,
		Gateway18TurnTokens: gw18,
		ReductionPct:        round2(reductionPct),
		TokensSaved18Turns:  classic18 - gw18,
		ScalingCurve:        curve,
	}, nil
}

func buildCodeModeGatewayTools() []*mcp.Tool {
	destructiveTrue := true
	return []*mcp.Tool{
		{
			Name:        "search_tools",
			Description: index.BuildSearchToolsDescription(),
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"query":             map[string]any{"type": "string", "description": "Search query or '*' to browse."},
					"server":            map[string]any{"type": "string", "description": "Optional server filter."},
					"limit":             map[string]any{"type": "integer", "description": "Max hits (default 10)."},
					"include_resources": map[string]any{"type": "boolean", "description": "Also include MCP resources."},
				},
				"required": []string{"query"},
			},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true},
		},
		{
			Name:        "execute",
			Description: index.BuildExecuteDescription(),
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"code":       map[string]any{"type": "string", "description": "JS program calling mcp.<server>.<tool>(args) or mcp.parallel(specs)."},
					"dry_run":    map[string]any{"type": "boolean", "description": "Preview mutations without calling upstreams."},
					"timeout_ms": map[string]any{"type": "integer", "description": "Optional timeout in ms."},
				},
				"required": []string{"code"},
			},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false, DestructiveHint: &destructiveTrue},
		},
	}
}

// --- Section 2: Startup Latency ---

func measureStartup(
	ctx context.Context,
	m *manifest.Manifest,
	probedLive map[string]*discover.ProbedServer,
	parallelWallMS float64,
	coldIters int,
	tmpDir string,
) (StartupReport, error) {
	serverNames := sortedMapKeys(m.UpstreamServers)
	var (
		metrics []ServerStartupMetrics
		seqSum  float64
	)

	for _, name := range serverNames {
		srv := m.UpstreamServers[name]
		if srv == nil {
			continue
		}
		mode := strings.ToLower(strings.TrimSpace(srv.Mode))
		if mode == "" {
			mode = "live"
		}
		sm := ServerStartupMetrics{
			Server:    name,
			Transport: srv.Transport,
			Mode:      mode,
		}
		if p, ok := probedLive[name]; ok && p != nil {
			sm.StartupMS = round2(float64(p.Duration.Microseconds()) / 1000.0)
			sm.ToolCount = len(p.Tools)
			sm.Probed = p.Error == ""
			sm.Error = p.Error
			if sm.Probed {
				seqSum += sm.StartupMS
			}
		}
		metrics = append(metrics, sm)
	}

	samples := make([]float64, 0, coldIters)
	for i := 0; i < coldIters; i++ {
		iterDir := filepath.Join(tmpDir, fmt.Sprintf("startup-%d", i))
		iterManifest := cloneManifestForBench(m, iterDir)
		start := time.Now()
		gw, err := sandbox.NewGateway(ctx, iterManifest)
		if err != nil {
			return StartupReport{}, fmt.Errorf("bench: cold gateway startup iter %d: %w", i, err)
		}
		samples = append(samples, elapsedMS(start))
		_ = gw.Close()
	}

	meanMS, _, minMS, maxMS := summarizeSamples(samples)
	var speedupSeq, speedupPar float64
	if meanMS > 0 {
		if seqSum > 0 {
			speedupSeq = round2(seqSum / meanMS)
		}
		if parallelWallMS > 0 {
			speedupPar = round2(parallelWallMS / meanMS)
		}
	}

	return StartupReport{
		Servers:             metrics,
		SequentialSumMS:     round2(seqSum),
		ParallelWallMS:      round2(parallelWallMS),
		GatewayStartupMS:    round2(meanMS),
		GatewayStartupMinMS: round2(minMS),
		GatewayStartupMaxMS: round2(maxMS),
		ColdIterations:      coldIters,
		SpeedupVsSeq:        speedupSeq,
		SpeedupVsParallel:   speedupPar,
	}, nil
}

// --- Section 3a: Safe Read-Only Live Tool Benchmark ---

func benchmarkLiveReadOnlyTools(
	ctx context.Context,
	m *manifest.Manifest,
	probedLive map[string]*discover.ProbedServer,
	opts Options,
	tmpDir string,
) []LiveToolBench {
	var poolOpts []upstream.PoolOption
	if opts.PoolTransportFactory != nil {
		poolOpts = append(poolOpts, upstream.WithTransportFactory(opts.PoolTransportFactory))
	}

	liveDir := filepath.Join(tmpDir, "live-exec")
	liveManifest := cloneManifestForBench(m, liveDir)
	gw, err := sandbox.NewGateway(ctx, liveManifest, sandbox.WithPoolOptions(poolOpts...))
	if err != nil {
		return nil
	}
	defer gw.Close()

	// Pre-populate index with probed tools so read-only classification is already known.
	for srvName, ps := range probedLive {
		if ps != nil && ps.Error == "" && len(ps.Tools) > 0 {
			gw.Index().UpsertServerTools(srvName, ps.Tools)
		}
	}

	serverNames := sortedMapKeys(probedLive)
	var results []LiveToolBench

	for _, srvName := range serverNames {
		ps := probedLive[srvName]
		if ps == nil || ps.Error != "" || len(ps.Tools) == 0 {
			continue
		}
		tool := pickSafeReadOnlyZeroArgTool(ps.Tools)
		if tool == nil {
			continue
		}

		res := LiveToolBench{
			Server:         srvName,
			Tool:           tool.Name,
			WarmIterations: opts.WarmIterations,
		}

		// 1. Cold persistent RPC via upstream pool.
		callCtx, cancel := context.WithTimeout(ctx, opts.ProbeTimeout)
		coldStart := time.Now()
		coldRes, coldErr := gw.Pool().CallTool(callCtx, srvName, tool.Name, map[string]any{})
		res.ColdMS = round2(elapsedMS(coldStart))
		cancel()
		if coldErr != nil {
			res.Error = coldErr.Error()
			results = append(results, res)
			continue
		}
		if raw, err := json.Marshal(coldRes); err == nil {
			res.RawPayloadBytes = len(raw)
		}

		// 2. Warm persistent RPC iterations directly on pool.
		warmSamples := make([]float64, 0, opts.WarmIterations)
		for i := 0; i < opts.WarmIterations; i++ {
			wCtx, wCancel := context.WithTimeout(ctx, opts.ProbeTimeout)
			wStart := time.Now()
			_, wErr := gw.Pool().CallTool(wCtx, srvName, tool.Name, map[string]any{})
			warmSamples = append(warmSamples, elapsedMS(wStart))
			wCancel()
			if wErr != nil {
				res.Error = wErr.Error()
				break
			}
		}
		if len(warmSamples) > 0 {
			mean, med, minV, maxV := summarizeSamples(warmSamples)
			res.WarmMeanMS = round2(mean)
			res.WarmMedianMS = round2(med)
			res.WarmMinMS = round2(minV)
			res.WarmMaxMS = round2(maxV)
			if mean > 0 {
				res.WarmSpeedup = round2(res.ColdMS / mean)
			}
		}

		// 3. Code-Mode execute() ResponseCache warm hit + Context Firewall filtering proof!
		jsCode := fmt.Sprintf(`
			const data = mcp.call(%q, %q, {});
			const count = Array.isArray(data) ? data.length : (data && typeof data === "object" ? Object.keys(data).length : 1);
			return { ok: true, count: count };
		`, srvName, tool.Name)

		// Prime ResponseCache.
		primeCtx, primeCancel := context.WithTimeout(ctx, opts.ProbeTimeout)
		primeRes, primeErr := gw.Execute(primeCtx, sandbox.ExecuteRequest{Code: jsCode})
		primeCancel()
		if primeErr == nil && primeRes != nil {
			if filtBytes, err := json.Marshal(primeRes.Result); err == nil {
				res.FilteredBytes = len(filtBytes)
				if res.RawPayloadBytes > 0 && res.RawPayloadBytes > res.FilteredBytes {
					res.CompressionPct = round2((1.0 - float64(res.FilteredBytes)/float64(res.RawPayloadBytes)) * 100.0)
				}
			}

			cacheSamples := make([]float64, 0, opts.WarmIterations)
			for i := 0; i < opts.WarmIterations; i++ {
				cStart := time.Now()
				cRes, cErr := gw.Execute(ctx, sandbox.ExecuteRequest{Code: jsCode})
				cacheSamples = append(cacheSamples, elapsedMS(cStart))
				if cErr != nil || cRes.CacheHits == 0 {
					break
				}
			}
			if len(cacheSamples) > 0 {
				cMean, cMed, _, _ := summarizeSamples(cacheSamples)
				res.CacheHitMeanMS = round3(cMean)
				res.CacheHitMedianMS = round3(cMed)
			}
		}

		results = append(results, res)
	}

	return results
}

func pickSafeReadOnlyZeroArgTool(tools []*mcp.Tool) *mcp.Tool {
	var candidates []*mcp.Tool
	for _, t := range tools {
		if t == nil || !isToolSafeReadOnlyZeroArg(t) {
			continue
		}
		candidates = append(candidates, t)
	}
	if len(candidates) == 0 {
		return nil
	}
	for _, pref := range preferredReadOnlyTools {
		for _, c := range candidates {
			if strings.EqualFold(c.Name, pref) || strings.HasSuffix(strings.ToLower(c.Name), "_"+pref) {
				return c
			}
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Name < candidates[j].Name
	})
	return candidates[0]
}

func isToolSafeReadOnlyZeroArg(t *mcp.Tool) bool {
	if t == nil || strings.TrimSpace(t.Name) == "" {
		return false
	}
	if t.Annotations != nil && t.Annotations.DestructiveHint != nil && *t.Annotations.DestructiveHint {
		return false
	}
	lower := strings.ToLower(t.Name)
	for _, bad := range forbiddenToolSubstrings {
		if strings.Contains(lower, bad) {
			return false
		}
	}
	// Require zero required parameters.
	if t.InputSchema != nil {
		raw, err := json.Marshal(t.InputSchema)
		if err == nil {
			var parsed struct {
				Required []string `json:"required"`
			}
			if json.Unmarshal(raw, &parsed) == nil && len(parsed.Required) > 0 {
				return false
			}
		}
	}
	if t.Annotations != nil && t.Annotations.ReadOnlyHint {
		return true
	}
	return strings.HasPrefix(lower, "list_") ||
		strings.HasPrefix(lower, "get_") ||
		strings.HasSuffix(lower, "_list") ||
		lower == "status" || lower == "health" || lower == "ping"
}

// --- Section 3b: 18-Operation Code-Mode Gateway Suite ---

func benchmarkCodeModeSuite(ctx context.Context, warmIters int, tmpDir string) (GatewayBench, error) {
	suiteDir := filepath.Join(tmpDir, "codemode-suite")
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(suiteDir, "blobs")
	m.Gateway.TelemetryPath = ":memory:"

	gw, err := sandbox.NewGateway(ctx, m)
	if err != nil {
		return GatewayBench{}, fmt.Errorf("bench: init suite gateway: %w", err)
	}
	defer gw.Close()

	seedBlob, err := gw.Blobs().Put("text/plain", []byte("bench-immutable-blob"))
	if err != nil {
		return GatewayBench{}, fmt.Errorf("bench: seed blob: %w", err)
	}

	type opSpec struct {
		name  string
		kind  string
		query string
		code  string
	}

	ops := []opSpec{
		{name: "discover_all_tools", kind: "search_tools", query: "*"},
		{name: "discover_incident_tools", kind: "search_tools", query: "github linear issues tasks"},
		{name: "cold_parallel_triage", kind: "execute", code: `const [g,l,p] = mcp.parallel([{call:"github.list_issues",args:{repo:"core-platform"}},{call:"linear.list_tasks",args:{team:"platform"}},{call:"prometheus.list_alerts",args:{env:"prod"}}]); return {g:g.length,l:l.length,p:p.length};`},
		{name: "warm_hit_1", kind: "execute", code: `return mcp.github.list_issues({repo:"core-platform"}).filter(i=>i.priority==="P0").map(i=>i.id);`},
		{name: "warm_hit_2", kind: "execute", code: `return mcp.linear.list_tasks({team:"platform"}).filter(t=>t.status==="blocked").map(t=>t.task_id);`},
		{name: "warm_hit_3", kind: "execute", code: `return mcp.prometheus.list_alerts({env:"prod"}).filter(a=>a.severity==="critical").map(a=>a.alert_id);`},
		{name: "warm_join_3way", kind: "execute", code: `const g=mcp.github.list_issues({repo:"core-platform"}); const l=mcp.linear.list_tasks({team:"platform"}); const p=mcp.prometheus.list_alerts({env:"prod"}); return g.filter(i=>i.priority==="P0").map(i=>({id:i.id, task:l.find(t=>t.github_issue_id===i.id).task_id, alert:p.find(a=>a.service===i.service).alert_id}));`},
		{name: "read_runbook_resource", kind: "execute", code: `return { len: resources.read("sre_kb","skill://sre-playbooks/auth-service/SKILL.md").length };`},
		{name: "read_blob_verified", kind: "execute", code: fmt.Sprintf(`return { ok: blobs.read(%q) === "bench-immutable-blob" };`, seedBlob.Path)},
		{name: "warm_hit_4", kind: "execute", code: `return mcp.github.list_issues({repo:"core-platform"}).length;`},
		{name: "warm_hit_5", kind: "execute", code: `return mcp.linear.list_tasks({team:"platform"}).length;`},
		{name: "warm_hit_6", kind: "execute", code: `return mcp.prometheus.list_alerts({env:"prod"}).length;`},
		{name: "warm_hit_7", kind: "execute", code: `return mcp.parallel([{call:"github.list_issues",args:{repo:"core-platform"}},{call:"linear.list_tasks",args:{team:"platform"}}]).map(x=>x.length);`},
		{name: "dry_run_mutation", kind: "execute", code: `return mcp.slack.post_message({channel:"#sre-war-room",text:"preview"});`},
		{name: "surgical_mutate_linear", kind: "execute", code: `return mcp.linear.update_task_status({task_ids:["LIN-215"],status:"in_progress",team:"platform"});`},
		{name: "post_mut_github_hit", kind: "execute", code: `return mcp.github.list_issues({repo:"core-platform"}).length;`},
		{name: "post_mut_linear_refetch", kind: "execute", code: `return mcp.linear.list_tasks({team:"platform"}).length;`},
		{name: "post_mut_blob_preserved", kind: "execute", code: fmt.Sprintf(`return { preserved: blobs.read(%q) === "bench-immutable-blob" };`, seedBlob.Path)},
	}

	var (
		bench        GatewayBench
		totalStart   = time.Now()
		githubHitOK  bool
		linearMissOK bool
		blobOK       bool
	)

	for i, op := range ops {
		stepStart := time.Now()
		step := OpBenchStep{
			Index: i + 1,
			Name:  op.name,
			Kind:  op.kind,
		}

		if op.kind == "search_tools" {
			_, err := gw.SearchTools(ctx, sandbox.SearchToolsRequest{Query: op.query, Limit: 10})
			if err != nil {
				return GatewayBench{}, fmt.Errorf("bench suite step %s: %w", op.name, err)
			}
			step.WallMS = round3(elapsedMS(stepStart))
		} else {
			dryRun := op.name == "dry_run_mutation"
			res, err := gw.Execute(ctx, sandbox.ExecuteRequest{Code: op.code, DryRun: dryRun})
			if err != nil {
				return GatewayBench{}, fmt.Errorf("bench suite step %s: %w", op.name, err)
			}
			step.WallMS = round3(elapsedMS(stepStart))
			step.UpstreamRPCs = res.UpstreamRPCs
			step.CacheHits = res.CacheHits
			step.BlobOffloads = res.BlobOffloads
			step.InvalidatedServers = res.InvalidatedServers

			bench.UpstreamRPCs += res.UpstreamRPCs
			bench.CacheHits += res.CacheHits
			bench.BlobOffloads += res.BlobOffloads

			switch op.name {
			case "post_mut_github_hit":
				githubHitOK = res.CacheHits == 1 && res.UpstreamRPCs == 0
			case "post_mut_linear_refetch":
				linearMissOK = res.UpstreamRPCs == 1 && res.CacheHits == 0
			case "post_mut_blob_preserved":
				if mOut, ok := res.Result.(map[string]any); ok {
					blobOK, _ = mOut["preserved"].(bool)
				}
			}
		}

		bench.Steps = append(bench.Steps, step)
	}

	bench.OpCount = len(ops)
	bench.TotalMS = round2(elapsedMS(totalStart))
	bench.SurgicalInvalidationVerified = githubHitOK && linearMissOK && blobOK

	// Dedicated warm cache hit microbenchmark (0 upstream RPCs per iter).
	warmCode := `return mcp.github.list_issues({repo:"core-platform"}).length;`
	warmSamples := make([]float64, 0, warmIters)
	for i := 0; i < warmIters; i++ {
		wStart := time.Now()
		res, err := gw.Execute(ctx, sandbox.ExecuteRequest{Code: warmCode})
		if err != nil {
			return GatewayBench{}, fmt.Errorf("bench warm cache iter %d: %w", i, err)
		}
		if res.CacheHits == 0 {
			return GatewayBench{}, fmt.Errorf("bench warm cache iter %d unexpectedly missed cache", i)
		}
		warmSamples = append(warmSamples, elapsedMS(wStart))
	}
	wMean, wMed, wMin, wMax := summarizeSamples(warmSamples)
	bench.WarmIterations = warmIters
	bench.WarmHitMeanMS = round3(wMean)
	bench.WarmHitMedianMS = round3(wMed)
	bench.WarmHitMinMS = round3(wMin)
	bench.WarmHitMaxMS = round3(wMax)

	return bench, nil
}

// --- Section 3c: Context Firewall Compression Proof ---

func benchmarkContextFirewall(ctx context.Context, tmpDir string) (ContextFirewallBench, error) {
	cfDir := filepath.Join(tmpDir, "context-firewall")
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(cfDir, "blobs")
	m.Gateway.TelemetryPath = ":memory:"

	gw, err := sandbox.NewGateway(ctx, m)
	if err != nil {
		return ContextFirewallBench{}, fmt.Errorf("bench context firewall gateway: %w", err)
	}
	defer gw.Close()

	// Build deterministic ~142 KB upstream payload.
	records := make([]map[string]any, 500)
	pad := strings.Repeat("verbose-upstream-json-log-payload-", 7)
	for i := range records {
		sev := "info"
		if i == 17 || i == 404 {
			sev = "critical"
		}
		records[i] = map[string]any{
			"id":       i + 1,
			"service":  fmt.Sprintf("svc-%d", i%12),
			"severity": sev,
			"trace":    fmt.Sprintf("trace-%04d:%s", i, pad),
		}
	}
	rawPayload, _ := json.Marshal(records)

	gw.Pool().Mock().RegisterToolHandler("github__list_issues", func(ctx context.Context, args map[string]any) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(rawPayload)}},
		}, nil
	})

	start := time.Now()
	res, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			const rows = mcp.github.list_issues({ repo: "cf-bench" });
			const crit = rows.filter(r => r.severity === "critical").map(r => ({ id: r.id, service: r.service }));
			return { total: rows.length, critical: crit };
		`,
	})
	if err != nil {
		return ContextFirewallBench{}, fmt.Errorf("bench context firewall execute: %w", err)
	}
	wallMS := elapsedMS(start)

	filteredBytes, _ := json.Marshal(res.Result)
	compPct := 0.0
	factor := 1.0
	if len(rawPayload) > 0 && len(filteredBytes) > 0 {
		compPct = (1.0 - float64(len(filteredBytes))/float64(len(rawPayload))) * 100.0
		factor = float64(len(rawPayload)) / float64(len(filteredBytes))
	}

	return ContextFirewallBench{
		RawPayloadBytes:     len(rawPayload),
		FilteredOutputBytes: len(filteredBytes),
		CompressionPct:      round2(compPct),
		ReductionFactor:     round2(factor),
		WallMS:              round2(wallMS),
	}, nil
}

// --- Section 3d: mcp.parallel() Wave Speedup ---

func benchmarkParallelWave(ctx context.Context, tmpDir string) (ParallelWaveBench, error) {
	pwDir := filepath.Join(tmpDir, "parallel-wave")
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(pwDir, "blobs")
	m.Gateway.TelemetryPath = ":memory:"

	gw, err := sandbox.NewGateway(ctx, m)
	if err != nil {
		return ParallelWaveBench{}, fmt.Errorf("bench parallel wave gateway: %w", err)
	}
	defer gw.Close()

	gw.Pool().Mock().SetToolDelay("github__list_issues", parallelBenchSimulatedDelay)
	gw.Pool().Mock().SetToolDelay("linear__list_tasks", parallelBenchSimulatedDelay)
	gw.Pool().Mock().SetToolDelay("prometheus__list_alerts", parallelBenchSimulatedDelay)

	// 1. Parallel wave via mcp.parallel().
	parStart := time.Now()
	_, err = gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			return mcp.parallel([
				{ call: "github.list_issues", args: { repo: "wave-par" } },
				{ call: "linear.list_tasks", args: { team: "wave-par" } },
				{ call: "prometheus.list_alerts", args: { env: "wave-par" } }
			]).map(r => r.length);
		`,
	})
	if err != nil {
		return ParallelWaveBench{}, fmt.Errorf("bench parallel wave: %w", err)
	}
	parMS := elapsedMS(parStart)

	// 2. Sequential calls with fresh args (no cache reuse).
	seqStart := time.Now()
	_, err = gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			const a = mcp.github.list_issues({ repo: "wave-seq" });
			const b = mcp.linear.list_tasks({ team: "wave-seq" });
			const c = mcp.prometheus.list_alerts({ env: "wave-seq" });
			return [a.length, b.length, c.length];
		`,
	})
	if err != nil {
		return ParallelWaveBench{}, fmt.Errorf("bench sequential wave: %w", err)
	}
	seqMS := elapsedMS(seqStart)

	speedup := 1.0
	if parMS > 0 {
		speedup = seqMS / parMS
	}

	return ParallelWaveBench{
		WaveSteps:            3,
		SimulatedStepDelayMS: float64(parallelBenchSimulatedDelay.Milliseconds()),
		ParallelMS:           round2(parMS),
		SequentialMS:         round2(seqMS),
		Speedup:              round2(speedup),
	}, nil
}

// --- Section 4: Perceived Latency Model ---

func computePerceivedLatency(r *Report, opts Options) PerceivedLatencyReport {
	var liveWarmMean, liveCacheMean float64
	var warmSum, cacheSum float64
	var warmCnt, cacheCnt int
	for _, lt := range r.Execution.LiveTools {
		if lt.Error == "" && lt.WarmMeanMS > 0 {
			warmSum += lt.WarmMeanMS
			warmCnt++
		}
		if lt.Error == "" && lt.CacheHitMeanMS > 0 {
			cacheSum += lt.CacheHitMeanMS
			cacheCnt++
		}
	}
	if warmCnt > 0 {
		liveWarmMean = round2(warmSum / float64(warmCnt))
	}
	if cacheCnt > 0 {
		liveCacheMean = round3(cacheSum / float64(cacheCnt))
	}

	measured := MeasuredLocalLatency{
		ClassicStartupSeqMS:      r.Startup.SequentialSumMS,
		ClassicStartupParMS:      r.Startup.ParallelWallMS,
		GatewayStartupMS:         r.Startup.GatewayStartupMS,
		Gateway18OpTotalMS:       r.Execution.Gateway.TotalMS,
		GatewayWarmHitMeanMS:     r.Execution.Gateway.WarmHitMeanMS,
		GatewayWarmHitMedianMS:   r.Execution.Gateway.WarmHitMedianMS,
		LiveWarmRPCMeanMS:        liveWarmMean,
		LiveCacheHitMeanMS:       liveCacheMean,
		ParallelWaveMS:           r.Execution.Gateway.ParallelWave.ParallelMS,
		SequentialWaveMS:         r.Execution.Gateway.ParallelWave.SequentialMS,
		ParallelWaveSpeedup:      r.Execution.Gateway.ParallelWave.Speedup,
		ContextFirewallSavingPct: r.Execution.Gateway.ContextFirewall.CompressionPct,
	}

	classicStartupSec := r.Startup.ParallelWallMS / 1000.0
	if classicStartupSec == 0 {
		classicStartupSec = r.Startup.SequentialSumMS / 1000.0
	}
	gwStartupSec := r.Startup.GatewayStartupMS / 1000.0

	classicTurns := SessionQueryCount
	gwTurns := GatewayConsolidatedTurns

	classicTokensPerTurn := r.Schema.Classic1TurnTokens
	if classicTokensPerTurn == 0 && len(r.Schema.ScalingCurve) > 0 {
		classicTokensPerTurn = r.Schema.ScalingCurve[0].ClassicTokens
	}
	gwTokensPerTurn := r.Schema.Gateway1TurnTokens

	classicPrefillSec := (float64(classicTokensPerTurn) * float64(classicTurns)) / opts.PrefillTokPerSec
	gwPrefillSec := (float64(gwTokensPerTurn) * float64(gwTurns)) / opts.PrefillTokPerSec
	gwEqualPrefillSec := (float64(gwTokensPerTurn) * float64(classicTurns)) / opts.PrefillTokPerSec

	classicInfSec := float64(classicTurns) * opts.BaseTurnSec
	gwInfSec := float64(gwTurns) * opts.BaseTurnSec

	classicExecMS := r.Execution.Gateway.TotalMS
	if liveWarmMean > 0 {
		classicExecMS = liveWarmMean * float64(SessionQueryCount)
	}
	classicExecSec := classicExecMS / 1000.0
	gwExecSec := r.Execution.Gateway.TotalMS / 1000.0

	classicWall := classicStartupSec + classicPrefillSec + classicInfSec + classicExecSec
	gwWall := gwStartupSec + gwPrefillSec + gwInfSec + gwExecSec
	gwEqualWall := gwStartupSec + gwEqualPrefillSec + classicInfSec + gwExecSec

	var speedupPct, speedupFactor, equalSpeedupPct float64
	if classicWall > 0 {
		speedupPct = (1.0 - gwWall/classicWall) * 100.0
		if gwWall > 0 {
			speedupFactor = classicWall / gwWall
		}
		equalSpeedupPct = (1.0 - gwEqualWall/classicWall) * 100.0
	}

	return PerceivedLatencyReport{
		MeasuredLocal: measured,
		ModeledEndToEnd: ModeledEndToEndLatency{
			PrefillTokPerSec:            opts.PrefillTokPerSec,
			BaseTurnSec:                 opts.BaseTurnSec,
			SessionOperations:           SessionQueryCount,
			ClassicTurns:                classicTurns,
			GatewayTurns:                gwTurns,
			ClassicStartupSec:           round3(classicStartupSec),
			ClassicPrefillSec:           round3(classicPrefillSec),
			ClassicInferenceSec:         round3(classicInfSec),
			ClassicExecSec:              round3(classicExecSec),
			ClassicWallSec:              round3(classicWall),
			GatewayStartupSec:           round3(gwStartupSec),
			GatewayPrefillSec:           round3(gwPrefillSec),
			GatewayInferenceSec:         round3(gwInfSec),
			GatewayExecSec:              round3(gwExecSec),
			GatewayWallSec:              round3(gwWall),
			SpeedupPct:                  round2(speedupPct),
			SpeedupFactor:               round2(speedupFactor),
			GatewayEqualTurnsPrefillSec: round3(gwEqualPrefillSec),
			GatewayEqualTurnsWallSec:    round3(gwEqualWall),
			EqualTurnsSpeedupPct:        round2(equalSpeedupPct),
			MethodologyNote:             "Modeled E2E combines [MEASURED] local startup, schema token counts, and sandbox execution timings with explicit LLM prefill throughput and base per-turn latency parameters.",
		},
	}
}

// --- Pure helpers ---

func marshalToolsPayloadBytes(tools []*mcp.Tool) (int, error) {
	raw, err := json.Marshal(tools)
	if err != nil {
		return 0, err
	}
	return len(raw), nil
}

func estimateTokens(rawBytes int) int {
	if rawBytes <= 0 {
		return 0
	}
	return (rawBytes + 3) / 4
}

func summarizeSamples(samples []float64) (mean, median, minV, maxV float64) {
	if len(samples) == 0 {
		return 0, 0, 0, 0
	}
	cp := slices.Clone(samples)
	sort.Float64s(cp)
	var sum float64
	for _, v := range cp {
		sum += v
	}
	mean = sum / float64(len(cp))
	minV = cp[0]
	maxV = cp[len(cp)-1]
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		median = cp[mid]
	} else {
		median = (cp[mid-1] + cp[mid]) / 2.0
	}
	return mean, median, minV, maxV
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func elapsedMS(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}

func formatInt(n int) string {
	neg := n < 0
	if neg {
		n = -n
	}
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		if neg {
			return "-" + s
		}
		return s
	}
	var out []byte
	rem := len(s) % 3
	if rem > 0 {
		out = append(out, s[:rem]...)
		if len(s) > rem {
			out = append(out, ',')
		}
	}
	for i := rem; i < len(s); i += 3 {
		out = append(out, s[i:i+3]...)
		if i+3 < len(s) {
			out = append(out, ',')
		}
	}
	if neg {
		return "-" + string(out)
	}
	return string(out)
}

func sanitizeCell(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "|", "/")
	if len(s) > 80 {
		return s[:77] + "..."
	}
	return s
}
