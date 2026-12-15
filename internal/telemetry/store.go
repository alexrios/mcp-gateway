package telemetry

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/metrics"
	segjson "github.com/segmentio/encoding/json"
)

const (
	// DefaultMaxFileBytes is the default active JSONL size cap before rotation (50 MiB).
	DefaultMaxFileBytes int64 = 50 << 20

	// writeChannelCap buffers async file writes off the request critical path.
	writeChannelCap = 2048

	// maxMemoryEvents bounds retained events in ":memory:" mode to prevent unbounded RAM growth.
	maxMemoryEvents = 100_000

	// maxTrackedLatencies caps stored latency samples for O(1) incremental Summary while
	// preserving exact nearest-rank P50/P95 for up to 100,000 events.
	maxTrackedLatencies = 100_000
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

type writeReq struct {
	ev       Event
	isFlush  bool
	needSeed bool
	done     chan error // buffered (cap 1) when caller waits for completion
}

type summaryAgg struct {
	mu                       sync.Mutex
	totalCalls               int64
	totalUpstreamRPCs        int64
	cacheHits                int64
	blobOffloads             int64
	totalClassicSchemaTokens int64
	totalGatewaySchemaTokens int64
	errorCount               int64
	totalWall                float64
	callsByTool              map[string]int64

	latencies []float64
	latSorted bool
	cachedP50 float64
	cachedP95 float64
	rngState  uint64
}

func newSummaryAgg() summaryAgg {
	return summaryAgg{
		callsByTool: make(map[string]int64, 4),
		rngState:    0x9e3779b97f4a7c15,
	}
}

func (a *summaryAgg) nextRand() uint64 {
	x := a.rngState
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	a.rngState = x
	return x * 2685821657736338717
}

func (a *summaryAgg) addLocked(ev Event) {
	a.totalCalls++
	a.totalUpstreamRPCs += int64(ev.UpstreamRPCs)
	a.cacheHits += int64(ev.CacheHits)
	a.blobOffloads += int64(ev.BlobOffloads)
	a.totalClassicSchemaTokens += int64(ev.ClassicSchemaTokens)
	a.totalGatewaySchemaTokens += int64(ev.GatewaySchemaTokens)
	if ev.Error != "" {
		a.errorCount++
	}
	a.callsByTool[ev.Tool]++
	a.totalWall += ev.WallMS

	if len(a.latencies) < maxTrackedLatencies {
		a.latencies = append(a.latencies, ev.WallMS)
		a.latSorted = false
	} else {
		slot := int(a.nextRand() % uint64(a.totalCalls))
		if slot < maxTrackedLatencies {
			a.latencies[slot] = ev.WallMS
			a.latSorted = false
		}
	}
}

func (a *summaryAgg) addEvent(ev Event) {
	a.mu.Lock()
	a.addLocked(ev)
	a.mu.Unlock()
}

func (a *summaryAgg) addBatch(events []Event) {
	a.mu.Lock()
	for i := range events {
		a.addLocked(events[i])
	}
	a.mu.Unlock()
}

func (a *summaryAgg) resetLocked() {
	a.totalCalls = 0
	a.totalUpstreamRPCs = 0
	a.cacheHits = 0
	a.blobOffloads = 0
	a.totalClassicSchemaTokens = 0
	a.totalGatewaySchemaTokens = 0
	a.errorCount = 0
	a.totalWall = 0
	clear(a.callsByTool)
	a.latencies = a.latencies[:0]
	a.latSorted = false
	a.cachedP50 = 0
	a.cachedP95 = 0
	a.rngState = 0x9e3779b97f4a7c15
}

func (a *summaryAgg) snapshot() StatsSummary {
	a.mu.Lock()
	defer a.mu.Unlock()

	calls := make(map[string]int64, len(a.callsByTool))
	for k, v := range a.callsByTool {
		calls[k] = v
	}

	summary := StatsSummary{
		Since:                    time.Time{},
		TotalCalls:               a.totalCalls,
		TotalUpstreamRPCs:        a.totalUpstreamRPCs,
		CacheHits:                a.cacheHits,
		BlobOffloads:             a.blobOffloads,
		TotalClassicSchemaTokens: a.totalClassicSchemaTokens,
		TotalGatewaySchemaTokens: a.totalGatewaySchemaTokens,
		ErrorCount:               a.errorCount,
		CallsByTool:              calls,
	}

	if summary.TotalClassicSchemaTokens > summary.TotalGatewaySchemaTokens {
		summary.TokensSaved = summary.TotalClassicSchemaTokens - summary.TotalGatewaySchemaTokens
	}
	if summary.TotalClassicSchemaTokens > 0 {
		summary.TokensSavedPct = (float64(summary.TokensSaved) / float64(summary.TotalClassicSchemaTokens)) * 100.0
	}

	if summary.TotalCalls == 0 {
		return summary
	}

	summary.AvgWallMS = a.totalWall / float64(summary.TotalCalls)
	if !a.latSorted {
		slices.Sort(a.latencies)
		a.cachedP50 = percentileNearestRank(a.latencies, 0.50)
		a.cachedP95 = percentileNearestRank(a.latencies, 0.95)
		a.latSorted = true
	}
	summary.P50WallMS = a.cachedP50
	summary.P95WallMS = a.cachedP95
	return summary
}

// Store persists and aggregates gateway telemetry events in an append-only JSONL file
// with automatic size-based rotation (or in memory when opened with "" or ":memory:").
// Safe for concurrent use: file-backed Record enqueues onto an async single-writer
// buffered channel with batch writes, while Summary(ctx, time.Time{}) serves from an
// incremental in-memory aggregator in O(1) after a flush barrier.
type Store struct {
	path         string
	inMemory     bool
	maxFileBytes int64

	sendMu sync.RWMutex
	closed bool

	// File-backed async writer state (file and curSize are owned exclusively by writerLoop).
	file          *os.File
	curSize       int64
	approxSize    atomic.Int64
	pendingWrites atomic.Int64
	aggSeeded     atomic.Bool
	writeCh       chan writeReq
	writerDone    chan struct{}
	closeErr      error

	// In-memory bounded ring buffer (for ":memory:" mode).
	memMu      sync.RWMutex
	memEvents  []Event
	memHead    int
	memWrapped bool

	agg summaryAgg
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
		s := &Store{
			path:         ":memory:",
			inMemory:     true,
			maxFileBytes: maxBytes,
			agg:          newSummaryAgg(),
		}
		s.aggSeeded.Store(true)
		return s, nil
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
	backupNonEmpty := false
	if st, err := os.Stat(resolved + ".1"); err == nil && st.Size() > 0 {
		backupNonEmpty = true
	}

	s := &Store{
		path:         resolved,
		file:         f,
		curSize:      curSize,
		maxFileBytes: maxBytes,
		writeCh:      make(chan writeReq, writeChannelCap),
		writerDone:   make(chan struct{}),
		agg:          newSummaryAgg(),
	}
	s.approxSize.Store(curSize)
	if curSize == 0 && !backupNonEmpty {
		s.aggSeeded.Store(true)
	}
	go s.writerLoop()
	return s, nil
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

	if math.IsNaN(ev.WallMS) || math.IsInf(ev.WallMS, 0) {
		return fmt.Errorf("telemetry: marshal event: invalid wall_ms %v", ev.WallMS)
	}

	if s.inMemory {
		s.sendMu.RLock()
		if s.closed {
			s.sendMu.RUnlock()
			return ErrStoreClosed
		}
		s.memMu.Lock()
		if len(s.memEvents) < maxMemoryEvents {
			s.memEvents = append(s.memEvents, ev)
			s.agg.addEvent(ev)
		} else {
			s.memEvents[s.memHead] = ev
			s.memHead = (s.memHead + 1) % maxMemoryEvents
			s.memWrapped = true
		}
		s.memMu.Unlock()
		s.sendMu.RUnlock()
		if metrics.Enabled() {
			recordOTelMetrics(ctx, ev)
		}
		return nil
	}

	var doneCh chan error
	if s.maxFileBytes > 0 {
		// Conservative line-length estimate so imminent rotations complete synchronously
		// while >99.99% of writes remain completely non-blocking async enqueues.
		estLen := int64(260 + len(ev.Tool) + len(ev.Error))
		if s.approxSize.Add(estLen) > s.maxFileBytes {
			doneCh = make(chan error, 1)
		}
	}

	s.sendMu.RLock()
	if s.closed {
		s.sendMu.RUnlock()
		return ErrStoreClosed
	}
	s.pendingWrites.Add(1)
	req := writeReq{
		ev:   ev,
		done: doneCh,
	}
	select {
	case s.writeCh <- req:
		s.sendMu.RUnlock()
	case <-ctx.Done():
		s.pendingWrites.Add(-1)
		s.sendMu.RUnlock()
		return ctx.Err()
	}

	if metrics.Enabled() {
		recordOTelMetrics(ctx, ev)
	}

	if doneCh != nil {
		select {
		case err := <-doneCh:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func recordOTelMetrics(ctx context.Context, ev Event) {
	var tokensSaved int64
	if ev.ClassicSchemaTokens > ev.GatewaySchemaTokens {
		tokensSaved = int64(ev.ClassicSchemaTokens - ev.GatewaySchemaTokens)
	}
	var elapsed time.Duration
	if ev.WallMS > 0 {
		elapsed = time.Duration(ev.WallMS * float64(time.Millisecond))
	}
	// Event records UpstreamRPCs (which includes non-cacheable mutations) rather than
	// cache misses separately, so cacheMisses is passed as 0 here.
	metrics.RecordRequest(
		ctx,
		ev.Tool,
		ev.Error != "",
		int64(ev.CacheHits),
		0,
		int64(ev.UpstreamRPCs),
		int64(ev.BlobOffloads),
		tokensSaved,
		elapsed,
	)
}

func (s *Store) writerLoop() {
	defer close(s.writerDone)

	batchBuf := make([]byte, 0, 16*1024)
	lineBuf := make([]byte, 0, 512)
	pendingAgg := make([]Event, 0, 64)
	var pendingCount int64

	flushBatch := func() error {
		var writeErr error
		if len(batchBuf) > 0 && s.file != nil {
			n, err := s.file.Write(batchBuf)
			s.curSize += int64(n)
			if err != nil {
				writeErr = fmt.Errorf("telemetry: write event: %w", err)
			}
			batchBuf = batchBuf[:0]
		}
		if len(pendingAgg) > 0 {
			if s.aggSeeded.Load() {
				s.agg.addBatch(pendingAgg)
			}
			pendingAgg = pendingAgg[:0]
		}
		if pendingCount > 0 {
			s.pendingWrites.Add(-pendingCount)
			pendingCount = 0
		}
		return writeErr
	}

	processReq := func(req writeReq) {
		if req.isFlush {
			err := flushBatch()
			if err == nil && req.needSeed && !s.aggSeeded.Load() {
				err = s.seedAggFromDiskLocked()
			}
			if req.done != nil {
				req.done <- err
			}
			return
		}

		var err error
		lineBuf, err = segjson.Append(lineBuf[:0], req.ev, segjson.EscapeHTML)
		if err != nil {
			s.pendingWrites.Add(-1)
			if req.done != nil {
				req.done <- fmt.Errorf("telemetry: marshal event: %w", err)
			}
			return
		}
		lineBuf = append(lineBuf, '\n')

		if s.maxFileBytes > 0 && (s.curSize+int64(len(batchBuf))) > 0 &&
			s.curSize+int64(len(batchBuf))+int64(len(lineBuf)) > s.maxFileBytes {
			if flushErr := flushBatch(); flushErr != nil && err == nil {
				err = flushErr
			}
			if rotErr := s.rotateWriter(); rotErr != nil && err == nil {
				err = rotErr
			}
		}

		if err == nil {
			batchBuf = append(batchBuf, lineBuf...)
			pendingAgg = append(pendingAgg, req.ev)
			pendingCount++
		} else {
			s.pendingWrites.Add(-1)
		}

		if req.done != nil {
			flushErr := flushBatch()
			if err == nil {
				err = flushErr
			}
			s.approxSize.Store(s.curSize)
			req.done <- err
		} else if len(batchBuf) >= 32*1024 {
			_ = flushBatch()
		}
	}

	for req := range s.writeCh {
		processReq(req)
	drain:
		for {
			select {
			case next, ok := <-s.writeCh:
				if !ok {
					break drain
				}
				processReq(next)
			default:
				break drain
			}
		}
		_ = flushBatch()
	}

	_ = flushBatch()
	if s.file != nil {
		s.closeErr = s.file.Close()
		s.file = nil
	}
}

func (s *Store) seedAggFromDiskLocked() error {
	s.agg.mu.Lock()
	s.agg.resetLocked()
	err := streamJSONLWithBackup(context.Background(), s.path, func(ev Event) {
		s.agg.addLocked(ev)
	})
	s.agg.mu.Unlock()
	if err != nil {
		return err
	}
	s.aggSeeded.Store(true)
	return nil
}

func (s *Store) rotateWriter() error {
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

func (s *Store) flushBarrier(ctx context.Context, needSeed bool) error {
	done := make(chan error, 1)
	s.sendMu.RLock()
	if s.closed {
		s.sendMu.RUnlock()
		return ErrStoreClosed
	}
	select {
	case s.writeCh <- writeReq{isFlush: true, needSeed: needSeed, done: done}:
		s.sendMu.RUnlock()
	case <-ctx.Done():
		s.sendMu.RUnlock()
		return ctx.Err()
	}

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Summary aggregates telemetry metrics for all events with timestamp >= since.
// Pass a zero time.Time to aggregate across all recorded events in O(1) via the
// incremental in-memory aggregator (flushing any pending async writes first).
func (s *Store) Summary(ctx context.Context, since time.Time) (StatsSummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return StatsSummary{}, err
	}

	s.sendMu.RLock()
	if s.closed {
		s.sendMu.RUnlock()
		return StatsSummary{}, ErrStoreClosed
	}
	s.sendMu.RUnlock()

	// Fast O(1) path for all-time summaries (e.g. GET /metrics).
	if since.IsZero() {
		if s.inMemory {
			s.memMu.RLock()
			wrapped := s.memWrapped
			var memSnapshot []Event
			if wrapped {
				memSnapshot = make([]Event, len(s.memEvents))
				n := copy(memSnapshot, s.memEvents[s.memHead:])
				copy(memSnapshot[n:], s.memEvents[:s.memHead])
			}
			s.memMu.RUnlock()
			if !wrapped {
				return s.agg.snapshot(), nil
			}
			return summarizeSlice(ctx, time.Time{}, memSnapshot)
		}

		if !s.aggSeeded.Load() || s.pendingWrites.Load() > 0 {
			if err := s.flushBarrier(ctx, true); err != nil {
				return StatsSummary{}, err
			}
		}
		return s.agg.snapshot(), nil
	}

	// Windowed summary (non-zero since).
	if s.inMemory {
		s.memMu.RLock()
		var memSnapshot []Event
		if len(s.memEvents) > 0 {
			memSnapshot = make([]Event, len(s.memEvents))
			if s.memWrapped {
				n := copy(memSnapshot, s.memEvents[s.memHead:])
				copy(memSnapshot[n:], s.memEvents[:s.memHead])
			} else {
				copy(memSnapshot, s.memEvents)
			}
		}
		s.memMu.RUnlock()
		return summarizeSlice(ctx, since, memSnapshot)
	}

	// Ensure all previously recorded async events are persisted before scanning files.
	if s.pendingWrites.Load() > 0 {
		if err := s.flushBarrier(ctx, false); err != nil {
			return StatsSummary{}, err
		}
	}

	summary := StatsSummary{
		Since:       since,
		CallsByTool: make(map[string]int64, 4),
	}
	sinceUTC := since.UTC()
	var totalWall float64
	latencies := make([]float64, 0, 256)

	accumulate := func(ev Event) {
		if ev.Timestamp.UTC().Before(sinceUTC) {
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

	if err := streamJSONLWithBackup(ctx, s.path, accumulate); err != nil {
		return StatsSummary{}, err
	}

	finalizeSummary(&summary, totalWall, latencies)
	return summary, nil
}

func summarizeSlice(ctx context.Context, since time.Time, events []Event) (StatsSummary, error) {
	summary := StatsSummary{
		Since:       since,
		CallsByTool: make(map[string]int64, 4),
	}
	hasSince := !since.IsZero()
	sinceUTC := since.UTC()
	var totalWall float64
	latencies := make([]float64, 0, len(events))

	for i := range events {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return StatsSummary{}, err
			}
		}
		ev := events[i]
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

	finalizeSummary(&summary, totalWall, latencies)
	return summary, nil
}

func finalizeSummary(summary *StatsSummary, totalWall float64, latencies []float64) {
	if summary.TotalClassicSchemaTokens > summary.TotalGatewaySchemaTokens {
		summary.TokensSaved = summary.TotalClassicSchemaTokens - summary.TotalGatewaySchemaTokens
	}
	if summary.TotalClassicSchemaTokens > 0 {
		summary.TokensSavedPct = (float64(summary.TokensSaved) / float64(summary.TotalClassicSchemaTokens)) * 100.0
	}
	if summary.TotalCalls == 0 {
		return
	}
	summary.AvgWallMS = totalWall / float64(summary.TotalCalls)
	slices.Sort(latencies)
	summary.P50WallMS = percentileNearestRank(latencies, 0.50)
	summary.P95WallMS = percentileNearestRank(latencies, 0.95)
}

// Close flushes all pending async writes and closes the underlying JSONL file handle.
// Safe to call multiple times.
func (s *Store) Close() error {
	s.sendMu.Lock()
	if s.closed {
		s.sendMu.Unlock()
		return nil
	}
	s.closed = true
	if !s.inMemory {
		close(s.writeCh)
	}
	s.sendMu.Unlock()

	if !s.inMemory {
		<-s.writerDone
		return s.closeErr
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
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		var ev Event
		rem, err := segjson.Parse(raw, &ev, 0)
		if err != nil || len(bytes.TrimSpace(rem)) != 0 {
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
