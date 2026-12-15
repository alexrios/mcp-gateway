package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/daemon"
	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/sandbox"
	"github.com/coreaiutils/mcp-gateway/internal/server"
)

var envPlaceholderRE = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// DoctorCmd checks manifest validity, secret env placeholders, 5-step Code-Mode MCP self-test, and live upstreams.
type DoctorCmd struct {
	Manifest string        `short:"m" help:"Path to gateway_manifest.yaml (optional when running --self-test)."`
	SelfTest bool          `name:"self-test" help:"Run the full 5-step Code-Mode MCP JSON-RPC 2.0 end-to-end self-test."`
	Live     bool          `help:"Ping all live upstream servers declared in the manifest."`
	Timeout  time.Duration `default:"10s" help:"Timeout for each live upstream ping."`
	JSON     bool          `help:"Emit machine-readable JSON output."`
}

type doctorLiveCheck struct {
	Server     string  `json:"server"`
	Transport  string  `json:"transport"`
	Mode       string  `json:"mode"`
	OK         bool    `json:"ok"`
	DurationMS float64 `json:"duration_ms"`
	Error      string  `json:"error,omitempty"`
}

type doctorReport struct {
	Healthy        bool                   `json:"healthy"`
	ManifestPath   string                 `json:"manifest_path,omitempty"`
	ManifestValid  bool                   `json:"manifest_valid"`
	ManifestError  string                 `json:"manifest_error,omitempty"`
	Servers        int                    `json:"servers"`
	IndexedTools   int                    `json:"indexed_tools"`
	ClassicTokens  int                    `json:"classic_schema_tokens,omitempty"`
	GatewayTokens  int                    `json:"gateway_schema_tokens,omitempty"`
	MissingEnvVars []string               `json:"missing_env_vars,omitempty"`
	SelfTest       *server.SelfTestReport `json:"self_test,omitempty"`
	LiveChecks     []doctorLiveCheck      `json:"live_checks,omitempty"`
}

func (c *DoctorCmd) Run(app *AppContext) error {
	report := doctorReport{
		Healthy:       true,
		ManifestValid: true,
	}

	var loadedManifest *manifest.Manifest
	manifestExplicit := strings.TrimSpace(c.Manifest)
	if manifestExplicit != "" || !c.SelfTest {
		m, path, err := loadManifestForCommand(manifestExplicit, app.Logger)
		if err != nil {
			report.Healthy = false
			report.ManifestValid = false
			report.ManifestError = err.Error()
		} else {
			loadedManifest = m
			report.ManifestPath = path
			report.Servers = len(m.UpstreamServers)
			report.MissingEnvVars = findMissingEnvVars(m)

			gw, gwErr := sandbox.NewGateway(app.Ctx, m, sandbox.WithLogger(app.Logger))
			if gwErr != nil {
				report.Healthy = false
				report.ManifestValid = false
				report.ManifestError = gwErr.Error()
			} else {
				report.IndexedTools = gw.Index().Stats().Tools
				classic, gwTok := gw.EstimateTokenFootprint()
				report.ClassicTokens = classic
				report.GatewayTokens = gwTok

				if c.Live {
					names := make([]string, 0, len(m.UpstreamServers))
					for name := range m.UpstreamServers {
						names = append(names, name)
					}
					sort.Strings(names)
					for _, name := range names {
						srv := m.UpstreamServers[name]
						if srv == nil || strings.EqualFold(srv.Mode, "mock") {
							continue
						}
						pingCtx, cancel := context.WithTimeout(app.Ctx, c.Timeout)
						rtt, pingErr := gw.Pool().Ping(pingCtx, name)
						cancel()
						chk := doctorLiveCheck{
							Server:     name,
							Transport:  srv.Transport,
							Mode:       srv.Mode,
							OK:         pingErr == nil,
							DurationMS: float64(rtt.Microseconds()) / 1000.0,
						}
						if pingErr != nil {
							chk.Error = pingErr.Error()
							report.Healthy = false
						}
						report.LiveChecks = append(report.LiveChecks, chk)
					}
				}
				_ = gw.Close()
			}
		}
	}

	if c.SelfTest {
		stReport, stErr := server.RunSelfTest(app.Ctx, nil)
		report.SelfTest = stReport
		if stErr != nil || stReport == nil || !stReport.Passed {
			report.Healthy = false
			if stErr != nil && report.ManifestError == "" {
				report.ManifestError = stErr.Error()
			}
		}
	}

	if c.JSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		printDoctorReport(report, loadedManifest)
	}

	if !report.Healthy {
		return errors.New("doctor checks failed")
	}
	return nil
}

func printDoctorReport(r doctorReport, _ *manifest.Manifest) {
	fmt.Println("mcpgw doctor")
	fmt.Println("============")
	if r.ManifestPath != "" || r.Servers > 0 || !r.ManifestValid {
		pathLabel := r.ManifestPath
		if pathLabel == "" {
			pathLabel = "(built-in mock manifest)"
		}
		if r.ManifestValid {
			fmt.Printf("[PASS] Manifest: %s (%d servers, %d pre-indexed tools)\n",
				pathLabel, r.Servers, r.IndexedTools)
			if r.GatewayTokens > 0 {
				if r.ClassicTokens > 0 {
					savings := 0.0
					if r.ClassicTokens > r.GatewayTokens {
						savings = float64(r.ClassicTokens-r.GatewayTokens) / float64(r.ClassicTokens) * 100
					}
					fmt.Printf("       O(1) Schema footprint: ~%d tokens (vs ~%d indexed classic, -%.1f%%)\n",
						r.GatewayTokens, r.ClassicTokens, savings)
				} else {
					fmt.Printf("       O(1) Schema footprint: ~%d tokens (2 tools: search_tools, execute)\n", r.GatewayTokens)
				}
			}
		} else {
			fmt.Printf("[FAIL] Manifest: %s\n", r.ManifestError)
		}
		if len(r.MissingEnvVars) > 0 {
			fmt.Printf("[WARN] Unset env placeholders: %s\n", strings.Join(r.MissingEnvVars, ", "))
		}
	}

	if r.SelfTest != nil {
		status := "PASS"
		if !r.SelfTest.Passed {
			status = "FAIL"
		}
		fmt.Printf("[%s] 5-Step Code-Mode MCP Self-Test (%.2fms, %d tools, ~%d tokens)\n",
			status, r.SelfTest.TotalDurationMS, r.SelfTest.ToolCount, r.SelfTest.ToolsListTokens)
		for i, step := range r.SelfTest.Steps {
			st := "PASS"
			if !step.Passed {
				st = "FAIL"
			}
			fmt.Printf("       %d. [%s] %-26s (%.2fms) %s\n", i+1, st, step.Name, step.DurationMS, step.Detail)
		}
	}

	if len(r.LiveChecks) > 0 {
		fmt.Println("Live Upstream Health:")
		for _, chk := range r.LiveChecks {
			if chk.OK {
				fmt.Printf("  [PASS] %-20s (%s) %.2fms\n", chk.Server, chk.Transport, chk.DurationMS)
			} else {
				fmt.Printf("  [FAIL] %-20s (%s) %.2fms: %s\n", chk.Server, chk.Transport, chk.DurationMS, chk.Error)
			}
		}
	}

	if sock, err := daemon.ExpandPath(daemon.DefaultSocketPath); err == nil {
		if _, statErr := os.Stat(sock); statErr == nil {
			fmt.Printf("[INFO] Shared daemon socket present: %s\n", sock)
		}
	}
}

func findMissingEnvVars(m *manifest.Manifest) []string {
	if m == nil {
		return nil
	}
	missingSet := make(map[string]struct{})
	checkRaw := func(raw string) {
		for _, match := range envPlaceholderRE.FindAllStringSubmatch(raw, -1) {
			name := match[1]
			if _, ok := os.LookupEnv(name); !ok {
				missingSet[name] = struct{}{}
			}
		}
	}
	for _, srv := range m.UpstreamServers {
		if srv == nil || strings.EqualFold(srv.Mode, "mock") {
			continue
		}
		for _, v := range srv.Env {
			checkRaw(v)
		}
		for _, v := range srv.Headers {
			checkRaw(v)
		}
		if srv.BearerTokenEnv != "" {
			if _, ok := os.LookupEnv(srv.BearerTokenEnv); !ok {
				missingSet[srv.BearerTokenEnv] = struct{}{}
			}
		}
		if auth := srv.EffectiveAuth(); auth != nil {
			checkRaw(auth.Token)
			checkRaw(auth.ClientSecret)
			if auth.TokenEnv != "" {
				if _, ok := os.LookupEnv(auth.TokenEnv); !ok {
					missingSet[auth.TokenEnv] = struct{}{}
				}
			}
		}
	}
	if len(missingSet) == 0 {
		return nil
	}
	out := make([]string, 0, len(missingSet))
	for k := range missingSet {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
