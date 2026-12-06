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

// DefaultMaxFileBytes is the default active JSONL size cap before rotation (50 MiB).
const DefaultMaxFileBytes int64 = 50 << 20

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
// with automatic size-based rotation (or in memory when opened with "" or ":memory:").
// Safe for concurrent use; Summary stream-parses outside the write lock so it never
// blocks concurrent Record calls.
type Store struct {
	mu           sync.RWMutex
	path         string
	inMemory     bool
	file         *os.File
	curSize      int64
	maxFileBytes int64
	memEvents    []Event
	closed       bool
}

// Open opens (or creates) an append-only JSONL telemetry store at path using
// DefaultMaxFileBytes (50 MiB) as the rotation threshold.
// Pass "" or ":memory:" for an ephemeral in-memory store.
func Open(path string) (*Store, error) {
	return OpenWithMaxBytes(path, DefaultMaxFileBytes)
}

// OpenWithMaxBytes opens (or creates) an append-only JSONL telemetry store at path
// that rotates the active file to <path>.1 whenever writing would exceed maxBytes.
// Non-positive maxBytes defaults to DefaultMaxFileBytes (50 MiB).
// Pass "" or ":memory:" for an ephemeral in-memory store.
func OpenWithMaxBytes(path string, maxBytes int64) (*Store, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxFileBytes
	}
	resolved, err := expandPath(strings.TrimSpace(path))
	if err != nil {
		return nil, fmt.Errorf("telemetry: expand path %q: %w", path, err)
	}
	if resolved == "" || resolved == ":memory:" {
		return &Store{
			path:         ":memory:",
			inMemory:     true,
			maxFileBytes: maxBytes,
		}, nil
	}

	dir := filepath.Dir(resolved)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("telemetry: create parent directory %q: %w", dir, err)
		}
	}

	f, err := os.OpenFile(resolved, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("telemetry: open %q: %w", resolved, err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("telemetry: chmod %q: %w", resolved, err)
	}

	var curSize int64
	if st, err := f.Stat(); err == nil {
		curSize = st.Size()
	}

	return &Store{
		path:         resolved,
		file:         f,
		curSize:      curSize,
		maxFileBytes: maxBytes,
	}, nil
}

// Record appends a telemetry event to the JSONL store, rotating to <path>.1
// when the active file would exceed maxFileBytes.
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

	var line []byte
	if !s.inMemory {
		var err error
		line, err = json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("telemetry: marshal event: %w", err)
		}
		line = append(line, '\n')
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

	if s.maxFileBytes > 0 && s.curSize > 0 && s.curSize+int64(len(line)) > s.maxFileBytes {
		if err := s.rotateLocked(); err != nil {
			return err
		}
	}

	n, err := s.file.Write(line)
	s.curSize += int64(n)
	if err != nil {
		return fmt.Errorf("telemetry: write event: %w", err)
	}
	return nil
}

func (s *Store) rotateLocked() error {
	if s.file != nil {
		if err := s.file.Close(); err != nil {
			return fmt.Errorf("telemetry: close before rotate: %w", err)
		}
		s.file = nil
	}
	backupPath := s.path + ".1"
	if err := os.Rename(s.path, backupPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		if f, openErr := os.OpenFile(s.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); openErr == nil {
			s.file = f
		}
		return fmt.Errorf("telemetry: rotate %q to %q: %w", s.path, backupPath, err)
	}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("telemetry: reopen after rotate %q: %w", s.path, err)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("telemetry: chmod after rotate %q: %w", s.path, err)
	}
	s.file = f
	s.curSize = 0
	return nil
}

// Summary aggregates telemetry metrics for all events with timestamp >= since.
// Pass a zero time.Time to aggregate across all recorded events.
// File parsing runs outside the store lock so Summary never blocks concurrent Record calls.
func (s *Store) Summary(ctx context.Context, since time.Time) (StatsSummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return StatsSummary{}, err
	}

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return StatsSummary{}, ErrStoreClosed
	}
	inMemory := s.inMemory
	path := s.path
	var memSnapshot []Event
	if inMemory && len(s.memEvents) > 0 {
		memSnapshot = make([]Event, len(s.memEvents))
		copy(memSnapshot, s.memEvents)
	}
	s.mu.RUnlock()

	summary := StatsSummary{
		Since:       since,
		CallsByTool: make(map[string]int64),
	}

	hasSince := !since.IsZero()
	sinceUTC := since.UTC()

	var totalWall float64
	var latencies []float64

	accumulate := func(ev Event) {
		if hasSince && ev.Timestamp.UTC().Before(sinceUTC) {
			return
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

	if inMemory {
		latencies = make([]float64, 0, len(memSnapshot))
		for _, ev := range memSnapshot {
			if err := ctx.Err(); err != nil {
				return StatsSummary{}, err
			}
			accumulate(ev)
		}
	} else {
		if err := streamJSONLWithBackup(ctx, path, accumulate); err != nil {
			return StatsSummary{}, err
		}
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

func streamJSONLWithBackup(ctx context.Context, activePath string, fn func(Event)) error {
	// Open active first, then rotated .1 backup; if a rotation occurred between the two opens,
	// both descriptors point to the same inode and we skip the duplicate backup handle.
	var activeFile, backupFile *os.File
	var activeInfo, backupInfo os.FileInfo

	if f, err := os.Open(activePath); err == nil {
		activeFile = f
		defer activeFile.Close()
		activeInfo, _ = f.Stat()
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("telemetry: open for summary %q: %w", activePath, err)
	}

	backupPath := activePath + ".1"
	if f, err := os.Open(backupPath); err == nil {
		backupFile = f
		defer backupFile.Close()
		backupInfo, _ = f.Stat()
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("telemetry: open rotated backup for summary %q: %w", backupPath, err)
	}

	if backupFile != nil {
		if activeInfo == nil || backupInfo == nil || !os.SameFile(activeInfo, backupInfo) {
			if err := scanJSONLFile(ctx, backupFile, backupPath, fn); err != nil {
				return err
			}
		}
	}
	if activeFile != nil {
		if err := scanJSONLFile(ctx, activeFile, activePath, fn); err != nil {
			return err
		}
	}
	return nil
}

func scanJSONLFile(ctx context.Context, f *os.File, path string, fn func(Event)) error {
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			// Skip malformed/partial trailing line cleanly without failing Summary.
			continue
		}
		fn(ev)
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("telemetry: scan %q: %w", path, err)
	}
	return nil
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
