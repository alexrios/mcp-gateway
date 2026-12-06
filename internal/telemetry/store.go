package telemetry

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrStoreClosed is returned when operations are attempted on a closed telemetry Store.
var ErrStoreClosed = errors.New("telemetry: store is closed")

// Event represents a single recorded MCP gateway tool invocation.
type Event struct {
	Timestamp           time.Time `json:"timestamp"`
	Tool                string    `json:"tool"`
	WallMS              float64   `json:"wall_ms"`
	UpstreamRPCs        int       `json:"upstream_rpcs"`
	CacheHits           int       `json:"cache_hits"`
	BlobOffloads        int       `json:"blob_offloads"`
	ClassicSchemaTokens int       `json:"classic_schema_tokens"`
	GatewaySchemaTokens int       `json:"gateway_schema_tokens"`
	Error               string    `json:"error,omitempty"`
}

// StatsSummary aggregates gateway telemetry metrics over a time window.
type StatsSummary struct {
	Since                    time.Time        `json:"since"`
	TotalCalls               int64            `json:"total_calls"`
	TotalUpstreamRPCs        int64            `json:"total_upstream_rpcs"`
	CacheHits                int64            `json:"cache_hits"`
	BlobOffloads             int64            `json:"blob_offloads"`
	TotalClassicSchemaTokens int64            `json:"total_classic_schema_tokens"`
	TotalGatewaySchemaTokens int64            `json:"total_gateway_schema_tokens"`
	TokensSaved              int64            `json:"tokens_saved"`
	TokensSavedPct           float64          `json:"tokens_saved_pct"`
	P50WallMS                float64          `json:"p50_wall_ms"`
	P95WallMS                float64          `json:"p95_wall_ms"`
	AvgWallMS                float64          `json:"avg_wall_ms"`
	ErrorCount               int64            `json:"error_count"`
	CallsByTool              map[string]int64 `json:"calls_by_tool,omitempty"`
}

// Store persists and aggregates gateway telemetry events in an append-only JSONL file
// (or in memory when opened with "" or ":memory:"). Safe for concurrent use.
type Store struct {
	mu        sync.Mutex
	path      string
	inMemory  bool
	file      *os.File
	memEvents []Event
	closed    bool
}

// Open opens (or creates) an append-only JSONL telemetry store at path.
// Pass "" or ":memory:" for an ephemeral in-memory store.
func Open(path string) (*Store, error) {
	resolved, err := expandPath(strings.TrimSpace(path))
	if err != nil {
		return nil, fmt.Errorf("telemetry: expand path %q: %w", path, err)
	}
	if resolved == "" || resolved == ":memory:" {
		return &Store{
			path:     ":memory:",
			inMemory: true,
		}, nil
	}

	dir := filepath.Dir(resolved)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("telemetry: create parent directory %q: %w", dir, err)
		}
	}

	f, err := os.OpenFile(resolved, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("telemetry: open %q: %w", resolved, err)
	}

	return &Store{
		path: resolved,
		file: f,
	}, nil
}

// Record appends a telemetry event to the JSONL store.
// If ev.Timestamp is zero, the current UTC time is recorded.
func (s *Store) Record(ctx context.Context, ev Event) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	} else {
		ev.Timestamp = ev.Timestamp.UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrStoreClosed
	}

	if s.inMemory {
		s.memEvents = append(s.memEvents, ev)
		return nil
	}

	line, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("telemetry: marshal event: %w", err)
	}
	line = append(line, '\n')
	if _, err := s.file.Write(line); err != nil {
		return fmt.Errorf("telemetry: write event: %w", err)
	}
	return nil
}

// Summary aggregates telemetry metrics for all events with timestamp >= since.
// Pass a zero time.Time to aggregate across all recorded events.
func (s *Store) Summary(ctx context.Context, since time.Time) (StatsSummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return StatsSummary{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return StatsSummary{}, ErrStoreClosed
	}

	var events []Event
	if s.inMemory {
		events = s.memEvents
	} else {
		loaded, err := readJSONLEvents(s.path)
		if err != nil {
			return StatsSummary{}, err
		}
		events = loaded
	}

	summary := StatsSummary{
		Since:       since,
		CallsByTool: make(map[string]int64),
	}

	hasSince := !since.IsZero()
	sinceUTC := since.UTC()

	var totalWall float64
	latencies := make([]float64, 0, len(events))

	for _, ev := range events {
		if hasSince && ev.Timestamp.UTC().Before(sinceUTC) {
			continue
		}
		summary.TotalCalls++
		summary.TotalUpstreamRPCs += int64(ev.UpstreamRPCs)
		summary.CacheHits += int64(ev.CacheHits)
		summary.BlobOffloads += int64(ev.BlobOffloads)
		summary.TotalClassicSchemaTokens += int64(ev.ClassicSchemaTokens)
		summary.TotalGatewaySchemaTokens += int64(ev.GatewaySchemaTokens)
		if ev.Error != "" {
			summary.ErrorCount++
		}
		summary.CallsByTool[ev.Tool]++
		totalWall += ev.WallMS
		latencies = append(latencies, ev.WallMS)
	}

	if summary.TotalClassicSchemaTokens > summary.TotalGatewaySchemaTokens {
		summary.TokensSaved = summary.TotalClassicSchemaTokens - summary.TotalGatewaySchemaTokens
	}
	if summary.TotalClassicSchemaTokens > 0 {
		summary.TokensSavedPct = (float64(summary.TokensSaved) / float64(summary.TotalClassicSchemaTokens)) * 100.0
	}

	if summary.TotalCalls == 0 {
		return summary, nil
	}

	summary.AvgWallMS = totalWall / float64(summary.TotalCalls)
	sort.Float64s(latencies)
	summary.P50WallMS = percentileNearestRank(latencies, 0.50)
	summary.P95WallMS = percentileNearestRank(latencies, 0.95)
	return summary, nil
}

// Close closes the underlying JSONL file handle. Safe to call multiple times.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.file != nil {
		err := s.file.Close()
		s.file = nil
		return err
	}
	return nil
}

func readJSONLEvents(path string) ([]Event, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("telemetry: open for summary %q: %w", path, err)
	}
	defer f.Close()

	var events []Event
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			// Skip malformed/partial trailing line cleanly without failing Summary.
			continue
		}
		events = append(events, ev)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("telemetry: scan %q: %w", path, err)
	}
	return events, nil
}

func percentileNearestRank(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

func expandPath(p string) (string, error) {
	if p == "" || p == ":memory:" || !strings.HasPrefix(p, "~") {
		return p, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if p == "~" {
		return home, nil
	}
	if strings.HasPrefix(p, "~/") {
		return filepath.Join(home, p[2:]), nil
	}
	return p, nil
}
