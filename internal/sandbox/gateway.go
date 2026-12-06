package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/alexrios/mcp-gateway/internal/blobs"
	"github.com/alexrios/mcp-gateway/internal/cache"
	"github.com/alexrios/mcp-gateway/internal/index"
	"github.com/alexrios/mcp-gateway/internal/manifest"
	"github.com/alexrios/mcp-gateway/internal/policy"
	"github.com/alexrios/mcp-gateway/internal/telemetry"
	"github.com/alexrios/mcp-gateway/internal/upstream"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

const (
	defaultSearchLimit     = 10
	maxSearchLimit         = 50
	defaultIndexParallel   = 8
	maxSandboxTimeoutMS    = 300_000
	defaultOffloadPreview  = 2048
	defaultOfflineCooldown = 30 * time.Second
)

// Option customizes a Gateway created via NewGateway.
type Option func(*gatewayOptions)

type gatewayOptions struct {
	logger          *slog.Logger
	poolOpts        []upstream.PoolOption
	cacheOpts       []cache.Option
	globalReadOnly  bool
	secretResolver  upstream.SecretResolver
	telemetryStore  *telemetry.Store
	offlineCooldown time.Duration
}

// WithLogger configures the structured logger (must write to stderr or io.Discard, never stdout).
func WithLogger(l *slog.Logger) Option {
	return func(o *gatewayOptions) {
		if l != nil {
			o.logger = l
		}
	}
}

// WithPoolOptions appends upstream.PoolOption overrides (e.g., WithTransportFactory, WithMockBackend).
func WithPoolOptions(opts ...upstream.PoolOption) Option {
	return func(o *gatewayOptions) {
		o.poolOpts = append(o.poolOpts, opts...)
	}
}

// WithCacheOptions appends cache.Option overrides (e.g., WithClock for deterministic TTL tests).
func WithCacheOptions(opts ...cache.Option) Option {
	return func(o *gatewayOptions) {
		o.cacheOpts = append(o.cacheOpts, opts...)
	}
}

// WithGlobalReadOnly enforces global read-only mode, blocking all non-dry-run mutating tool calls.
func WithGlobalReadOnly(readOnly bool) Option {
	return func(o *gatewayOptions) {
		o.globalReadOnly = readOnly
	}
}

// WithSecretResolver overrides the secret resolver passed to the upstream pool.
func WithSecretResolver(r upstream.SecretResolver) Option {
	return func(o *gatewayOptions) {
		if r != nil {
			o.secretResolver = r
		}
	}
}

// WithTelemetryStore injects a pre-opened telemetry store instead of opening manifest.Gateway.TelemetryPath.
func WithTelemetryStore(store *telemetry.Store) Option {
	return func(o *gatewayOptions) {
		if store != nil {
			o.telemetryStore = store
		}
	}
}

// WithOfflineCooldown overrides the negative-cache cooldown duration before SearchTools
// re-dials a previously unreachable upstream server (defaults to 30s).
func WithOfflineCooldown(d time.Duration) Option {
	return func(o *gatewayOptions) {
		if d > 0 {
			o.offlineCooldown = d
		}
	}
}

// SearchToolsRequest specifies parameters for Gateway.SearchTools.
type SearchToolsRequest struct {
	Query            string `json:"query" jsonschema:"Search query or '*' to browse."`
	Server           string `json:"server,omitempty" jsonschema:"Optional server filter."`
	Limit            int    `json:"limit,omitempty" jsonschema:"Max hits (default 10)."`
	IncludeResources bool   `json:"include_resources,omitempty" jsonschema:"Also include MCP resources."`
}

// SearchToolsResult is the compact discovery payload returned by Gateway.SearchTools.
type SearchToolsResult struct {
	Query      string            `json:"query"`
	Server     string            `json:"server,omitempty"`
	Tools      []index.SearchHit `json:"tools"`
	Resources  []index.SearchHit `json:"resources,omitempty"`
	Warnings   []string          `json:"warnings,omitempty"`
	IndexStats index.IndexStats  `json:"index_stats"`
	WallMS     float64           `json:"wall_ms"`
}

// ExecuteRequest specifies parameters for Gateway.Execute.
type ExecuteRequest struct {
	Code          string `json:"code" jsonschema:"JS program calling mcp.<server>.<tool>(args) or mcp.parallel(specs)."`
	DryRun        bool   `json:"dry_run,omitempty" jsonschema:"Preview mutations without calling upstreams."`
	TimeoutMS     int    `json:"timeout_ms,omitempty" jsonschema:"Optional timeout in ms."`
	ForceReadOnly bool   `json:"-"` // Server-enforced per-session read-only override; never exposed in JSON/MCP schema.
}

// DryRunCall describes a mutating tool call intercepted while dry_run=true.
type DryRunCall struct {
	Server string         `json:"server"`
	Tool   string         `json:"tool"`
	Args   map[string]any `json:"args,omitempty"`
}

// ExecuteResult is the structured execution payload returned by Gateway.Execute.
type ExecuteResult struct {
	Result             any          `json:"result"`
	Logs               []string     `json:"logs,omitempty"`
	Offloaded          bool         `json:"offloaded,omitempty"`
	DryRun             bool         `json:"dry_run,omitempty"`
	DryRunCalls        []DryRunCall `json:"dry_run_calls,omitempty"`
	UpstreamRPCs       int          `json:"upstream_rpcs"`
	CacheHits          int          `json:"cache_hits"`
	BlobOffloads       int          `json:"blob_offloads"`
	InvalidatedServers []string     `json:"invalidated_servers,omitempty"`
	WallMS             float64      `json:"wall_ms"`
}

type offlineFailure struct {
	failedAt time.Time
	reason   string
}

type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// Gateway is the core Code-Mode MCP runtime uniting lazy upstream multiplexing,
// BM25 tool discovery, isolated goja JavaScript execution, TTL response caching,
// SHA-256 blob offloading, policy authorization, secret redaction, and telemetry.
type Gateway struct {
	mu              sync.RWMutex
	manifest        *manifest.Manifest
	pool            *upstream.Pool
	cache           *cache.ResponseCache
	blobs           *blobs.Store
	index           *index.Index
	policy          *policy.Engine
	redactor        *policy.Redactor
	telemetry       *telemetry.Store
	ownsTelemetry   bool
	logger          *slog.Logger
	globalReadOnly  bool
	offlineCooldown time.Duration

	indexedServers map[string]bool
	indexedRes     map[string]bool
	offlineServers map[string]offlineFailure
	indexSF        singleflight.Group
	resIndexSF     singleflight.Group
	closeOnce      sync.Once
}

// NewGateway initializes a Code-Mode Gateway from m without spawning any live upstream
// subprocesses. Mock servers are bootstrapped into the in-memory index immediately;
// live servers are discovered and connected lazily on demand via singleflight.
func NewGateway(ctx context.Context, m *manifest.Manifest, opts ...Option) (*Gateway, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cfg := gatewayOptions{
		logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		secretResolver:  policy.NewSecretResolver(),
		offlineCooldown: defaultOfflineCooldown,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var cloned *manifest.Manifest
	if m == nil {
		cloned = manifest.DefaultManifest()
	} else {
		cloned = cloneManifest(m)
		cloned.ApplyDefaults()
		if err := cloned.Validate(); err != nil {
			return nil, fmt.Errorf("sandbox: invalid manifest: %w", err)
		}
	}

	polEngine := policy.NewEngine(cloned.Policy)
	redactor, err := policy.NewRedactor(cloned.Policy.RedactPatterns)
	if err != nil {
		return nil, fmt.Errorf("sandbox: compile redactor: %w", err)
	}

	blobStore, err := blobs.NewStoreWithLimit(cloned.Gateway.BlobsDir, cloned.Gateway.MaxBlobBytes, cloned.Gateway.MaxBlobDirBytes)
	if err != nil {
		return nil, fmt.Errorf("sandbox: init blob store: %w", err)
	}

	telStore := cfg.telemetryStore
	ownsTel := false
	if telStore == nil {
		telStore, err = telemetry.OpenWithMaxBytes(cloned.Gateway.TelemetryPath, cloned.Gateway.MaxTelemetryBytes)
		if err != nil {
			return nil, fmt.Errorf("sandbox: open telemetry store: %w", err)
		}
		ownsTel = true
	}

	cacheOpts := make([]cache.Option, 0, len(cfg.cacheOpts)+1)
	cacheOpts = append(cacheOpts, cache.WithMaxEntries(cloned.Gateway.MaxCacheEntries))
	cacheOpts = append(cacheOpts, cfg.cacheOpts...)
	respCache := cache.NewResponseCache(cacheOpts...)
	idx := index.New()
	idx.ConfigureFromManifest(cloned)

	gw := &Gateway{
		manifest:        cloned,
		cache:           respCache,
		blobs:           blobStore,
		index:           idx,
		policy:          polEngine,
		redactor:        redactor,
		telemetry:       telStore,
		ownsTelemetry:   ownsTel,
		logger:          cfg.logger,
		globalReadOnly:  cfg.globalReadOnly || cloned.Policy.ReadOnly,
		offlineCooldown: cfg.offlineCooldown,
		indexedServers:  make(map[string]bool),
		indexedRes:      make(map[string]bool),
		offlineServers:  make(map[string]offlineFailure),
	}

	poolOpts := make([]upstream.PoolOption, 0, len(cfg.poolOpts)+6)
	poolOpts = append(poolOpts,
		upstream.WithLogger(cfg.logger),
		upstream.WithRPCTimeout(cloned.Gateway.EffectiveRPCTimeout()),
		upstream.WithSecretResolver(cfg.secretResolver),
		upstream.WithRedactor(redactor),
		upstream.WithOnToolListChanged(func(server string) {
			gw.invalidateServerIndex(server)
		}),
		upstream.WithOnResourceUpdated(func(server, _ string) {
			gw.cache.InvalidateServer(server)
		}),
	)
	poolOpts = append(poolOpts, cfg.poolOpts...)

	gw.pool = upstream.NewPool(upstream.ServersFromManifest(cloned), poolOpts...)

	// Bootstrap deterministic mock servers into the index immediately (zero live spawns, zero RPCs).
	gw.bootstrapMockServersLocked(cloned)

	return gw, nil
}

func (g *Gateway) bootstrapMockServersLocked(m *manifest.Manifest) {
	if m == nil || g.pool == nil {
		return
	}
	mock := g.pool.Mock()
	for name, srv := range m.UpstreamServers {
		if srv == nil || !strings.EqualFold(strings.TrimSpace(srv.Mode), "mock") {
			continue
		}
		if tools := mock.ListTools(name); len(tools) > 0 {
			g.index.UpsertServerTools(name, tools)
		}
		if resources := mock.ListResources(name); len(resources) > 0 {
			g.index.UpsertServerResources(name, resources)
		}
		g.indexedServers[name] = true
		g.indexedRes[name] = true
	}
}

func (g *Gateway) invalidateServerIndex(server string) {
	g.mu.Lock()
	delete(g.indexedServers, server)
	delete(g.indexedRes, server)
	delete(g.offlineServers, server)
	g.mu.Unlock()
}

// RedactString scrubs known secret patterns from s using the active policy redactor.
func (g *Gateway) RedactString(s string) string {
	g.mu.RLock()
	r := g.redactor
	g.mu.RUnlock()
	if r == nil {
		return s
	}
	return r.RedactString(s)
}

func (g *Gateway) redactError(err error) error {
	if err == nil {
		return nil
	}
	orig := err.Error()
	redacted := g.RedactString(orig)
	if redacted == orig {
		return err
	}
	return &redactedError{msg: redacted, err: err}
}

func (g *Gateway) clearOfflineCooldown(server string) {
	g.mu.Lock()
	delete(g.offlineServers, server)
	g.mu.Unlock()
}

func (g *Gateway) checkOfflineCooldown(server string, now time.Time) (string, bool) {
	g.mu.RLock()
	fail, ok := g.offlineServers[server]
	cooldown := g.offlineCooldown
	g.mu.RUnlock()
	if !ok || cooldown <= 0 {
		return "", false
	}
	if now.Sub(fail.failedAt) < cooldown {
		return fail.reason, true
	}
	return "", false
}

func (g *Gateway) recordOfflineFailure(server string, err error) string {
	reason := g.RedactString(err.Error())
	g.mu.Lock()
	g.offlineServers[server] = offlineFailure{
		failedAt: time.Now(),
		reason:   reason,
	}
	g.mu.Unlock()
	return reason
}

// SearchTools lazily indexes matching live upstream servers concurrently (tolerating unreachable
// servers cleanly with warnings) and ranks matching tools/resources using pure-Go BM25.
func (g *Gateway) SearchTools(ctx context.Context, req SearchToolsRequest) (*SearchToolsResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()

	limit := req.Limit
	if limit <= 0 {
		limit = defaultSearchLimit
	}
	if limit > maxSearchLimit {
		limit = maxSearchLimit
	}

	serverFilter := strings.TrimSpace(req.Server)
	targets, err := g.targetServersForSearch(serverFilter)
	if err != nil {
		redactedErr := g.redactError(err)
		g.recordTelemetry(ctx, "search_tools", elapsedMS(start), 0, 0, 0, redactedErr)
		return nil, redactedErr
	}

	var (
		warnMu   sync.Mutex
		warnings []string
	)
	addWarning := func(msg string) {
		warnMu.Lock()
		warnings = append(warnings, msg)
		warnMu.Unlock()
	}

	// Lazily index unindexed servers concurrently; an individual offline server never fails discovery.
	now := time.Now()
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(defaultIndexParallel)
	for _, srvName := range targets {
		name := srvName
		eg.Go(func() error {
			if serverFilter != "" {
				// Explicit server filter clears cooldown so the caller can probe/recover immediately.
				g.clearOfflineCooldown(name)
			} else if reason, inCooldown := g.checkOfflineCooldown(name, now); inCooldown {
				addWarning(fmt.Sprintf("server %q tools unavailable (cached offline): %s", name, reason))
				return nil
			}
			if idxErr := g.ensureServerIndexed(egCtx, name); idxErr != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				reason := g.recordOfflineFailure(name, idxErr)
				g.logger.Warn("lazy tool indexing failed for server", "server", name, "err", reason)
				addWarning(fmt.Sprintf("server %q tools unavailable: %s", name, reason))
				return nil
			}
			g.clearOfflineCooldown(name)
			if req.IncludeResources {
				if resErr := g.ensureServerResourcesIndexed(egCtx, name); resErr != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					g.logger.Debug("lazy resource indexing skipped for server", "server", name, "err", g.RedactString(resErr.Error()))
				}
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		redactedErr := g.redactError(err)
		g.recordTelemetry(ctx, "search_tools", elapsedMS(start), 0, 0, 0, redactedErr)
		return nil, redactedErr
	}

	stats := g.index.Stats()
	fetchLimit := limit
	if req.IncludeResources {
		fetchLimit = max(limit*2, limit+stats.Resources)
	} else if stats.Resources > 0 {
		fetchLimit = limit + stats.Resources
	}

	rawHits := g.index.Search(req.Query, serverFilter, fetchLimit)
	toolHits := make([]index.SearchHit, 0, min(limit, len(rawHits)))
	var resourceHits []index.SearchHit
	for _, h := range rawHits {
		switch h.Kind {
		case "tool":
			if len(toolHits) < limit {
				toolHits = append(toolHits, h)
			}
		case "resource":
			if req.IncludeResources && len(resourceHits) < limit {
				resourceHits = append(resourceHits, h)
			}
		}
	}

	sort.Strings(warnings)
	wallMS := elapsedMS(start)
	res := &SearchToolsResult{
		Query:      req.Query,
		Server:     serverFilter,
		Tools:      toolHits,
		Resources:  resourceHits,
		Warnings:   warnings,
		IndexStats: stats,
		WallMS:     wallMS,
	}

	g.recordTelemetry(ctx, "search_tools", wallMS, 0, 0, 0, nil)
	return res, nil
}

func (g *Gateway) targetServersForSearch(serverFilter string) ([]string, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	if serverFilter != "" {
		for name := range g.manifest.UpstreamServers {
			if strings.EqualFold(name, serverFilter) {
				return []string{name}, nil
			}
		}
		return nil, fmt.Errorf("%w: %q", upstream.ErrUnknownServer, serverFilter)
	}

	names := make([]string, 0, len(g.manifest.UpstreamServers))
	for name, srv := range g.manifest.UpstreamServers {
		if srv != nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names, nil
}

func (g *Gateway) ensureServerIndexed(ctx context.Context, server string) error {
	g.mu.RLock()
	if g.indexedServers[server] {
		g.mu.RUnlock()
		return nil
	}
	_, exists := g.manifest.UpstreamServers[server]
	g.mu.RUnlock()
	if !exists {
		return fmt.Errorf("%w: %q", upstream.ErrUnknownServer, server)
	}

	_, err, _ := g.indexSF.Do(server, func() (any, error) {
		g.mu.RLock()
		if g.indexedServers[server] {
			g.mu.RUnlock()
			return nil, nil
		}
		g.mu.RUnlock()

		tools, listErr := g.pool.ListTools(ctx, server)
		if listErr != nil {
			return nil, listErr
		}

		g.index.UpsertServerTools(server, tools)
		g.mu.Lock()
		g.indexedServers[server] = true
		g.mu.Unlock()
		return nil, nil
	})
	return err
}

func (g *Gateway) ensureServerResourcesIndexed(ctx context.Context, server string) error {
	g.mu.RLock()
	if g.indexedRes[server] {
		g.mu.RUnlock()
		return nil
	}
	_, exists := g.manifest.UpstreamServers[server]
	g.mu.RUnlock()
	if !exists {
		return fmt.Errorf("%w: %q", upstream.ErrUnknownServer, server)
	}

	_, err, _ := g.resIndexSF.Do(server, func() (any, error) {
		g.mu.RLock()
		if g.indexedRes[server] {
			g.mu.RUnlock()
			return nil, nil
		}
		g.mu.RUnlock()

		resources, listErr := g.pool.ListResources(ctx, server)
		if listErr != nil {
			return nil, listErr
		}

		g.index.UpsertServerResources(server, resources)
		g.mu.Lock()
		g.indexedRes[server] = true
		g.mu.Unlock()
		return nil, nil
	})
	return err
}

// ReloadManifest hot-reloads manifest configuration atomically without dropping unchanged
// live upstream sessions or cached blobs.
func (g *Gateway) ReloadManifest(ctx context.Context, next *manifest.Manifest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if next == nil {
		return errors.New("sandbox: nil manifest")
	}

	cloned := cloneManifest(next)
	cloned.ApplyDefaults()
	if err := cloned.Validate(); err != nil {
		return fmt.Errorf("sandbox: invalid manifest on reload: %w", err)
	}

	polEngine := policy.NewEngine(cloned.Policy)
	redactor, err := policy.NewRedactor(cloned.Policy.RedactPatterns)
	if err != nil {
		return fmt.Errorf("sandbox: compile redactor on reload: %w", err)
	}

	g.mu.Lock()
	old := g.manifest

	var removed []string
	for name := range old.UpstreamServers {
		if _, ok := cloned.UpstreamServers[name]; !ok {
			removed = append(removed, name)
		}
	}

	g.manifest = cloned
	g.policy = polEngine
	g.redactor = redactor
	clear(g.offlineServers)

	for _, name := range removed {
		delete(g.indexedServers, name)
		delete(g.indexedRes, name)
	}
	// Re-index servers whose mode/transport/command/url changed.
	for name, srv := range cloned.UpstreamServers {
		oldSrv := old.UpstreamServers[name]
		if oldSrv == nil || srv == nil || !sameServerSpec(oldSrv, srv) {
			delete(g.indexedServers, name)
			delete(g.indexedRes, name)
		}
	}
	g.mu.Unlock()

	g.pool.SetRedactor(redactor)
	g.pool.UpdateServers(upstream.ServersFromManifest(cloned))
	g.index.ConfigureFromManifest(cloned)

	for _, name := range removed {
		g.index.RemoveServer(name)
		g.cache.InvalidateServer(name)
	}

	g.mu.Lock()
	g.bootstrapMockServersLocked(cloned)
	g.mu.Unlock()

	return nil
}

func sameServerSpec(a, b *manifest.UpstreamServer) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Mode != b.Mode || a.Transport != b.Transport || a.URL != b.URL {
		return false
	}
	binA, argsA := a.FullCommand()
	binB, argsB := b.FullCommand()
	if binA != binB || len(argsA) != len(argsB) {
		return false
	}
	for i := range argsA {
		if argsA[i] != argsB[i] {
			return false
		}
	}
	return true
}

// ListResources returns all currently indexed MCP resources without eagerly spawning live servers.
func (g *Gateway) ListResources(ctx context.Context) ([]upstream.ResourceMeta, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	indexed := g.index.AllResources()
	mockDigest := make(map[string]upstream.ResourceMeta)
	for _, m := range g.pool.Mock().ResourceMetas("") {
		mockDigest[m.Server+"\x00"+m.URI] = m
	}

	out := make([]upstream.ResourceMeta, 0, len(indexed))
	for _, r := range indexed {
		meta := upstream.ResourceMeta{
			Server:      r.Server,
			URI:         r.URI,
			Name:        r.Name,
			Description: r.Description,
			MimeType:    r.MimeType,
		}
		if mm, ok := mockDigest[r.Server+"\x00"+r.URI]; ok {
			meta.SHA256 = mm.SHA256
			meta.SizeBytes = mm.SizeBytes
		}
		out = append(out, meta)
	}
	return out, nil
}

// ReadResource reads either a content-addressed blob ("blob://<relPath>") via SHA-256-verified
// blobs.Store, or an upstream MCP resource by URI.
func (g *Gateway) ReadResource(ctx context.Context, uri string) ([]byte, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	trimmed := strings.TrimSpace(uri)
	if trimmed == "" {
		return nil, "", upstream.ErrUnknownResource
	}

	if strings.HasPrefix(trimmed, "blob://") {
		relPath := strings.TrimPrefix(trimmed, "blob://")
		data, ref, err := g.blobs.Read(relPath)
		if err != nil {
			return nil, "", g.redactError(err)
		}
		return data, ref.MimeType, nil
	}

	// Look up owning server in the index first.
	for _, r := range g.index.AllResources() {
		if r.URI == trimmed {
			data, mt, err := g.pool.ReadResource(ctx, r.Server, trimmed)
			if err != nil {
				return nil, "", g.redactError(err)
			}
			return data, mt, nil
		}
	}

	// Fallback: check configured mock servers.
	g.mu.RLock()
	var mockServers []string
	for name, srv := range g.manifest.UpstreamServers {
		if srv != nil && strings.EqualFold(strings.TrimSpace(srv.Mode), "mock") {
			mockServers = append(mockServers, name)
		}
	}
	g.mu.RUnlock()
	sort.Strings(mockServers)
	for _, name := range mockServers {
		if data, mt, err := g.pool.ReadResource(ctx, name, trimmed); err == nil {
			return data, mt, nil
		}
	}

	return nil, "", g.redactError(fmt.Errorf("%w: %s", upstream.ErrUnknownResource, trimmed))
}

// SearchToolsDescription returns the strictly O(1) MCP tool description for search_tools.
func (g *Gateway) SearchToolsDescription() string {
	return index.BuildSearchToolsDescription()
}

// ExecuteDescription returns the strictly O(1) MCP tool description for execute.
func (g *Gateway) ExecuteDescription() string {
	return index.BuildExecuteDescription()
}

// EstimateTokenFootprint estimates classic upstream tool schema tokens (from indexed tools)
// versus mcpgw's strictly O(1) 2-tool surface.
func (g *Gateway) EstimateTokenFootprint() (classicTokens, gatewayTokens int) {
	// Gateway O(1) 2-tool surface footprint.
	gwTools := []map[string]any{
		{
			"name":        "search_tools",
			"description": g.SearchToolsDescription(),
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"query":             map[string]any{"type": "string"},
					"server":            map[string]any{"type": "string"},
					"limit":             map[string]any{"type": "integer"},
					"include_resources": map[string]any{"type": "boolean"},
				},
				"required": []string{"query"},
			},
		},
		{
			"name":        "execute",
			"description": g.ExecuteDescription(),
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"code":       map[string]any{"type": "string"},
					"dry_run":    map[string]any{"type": "boolean"},
					"timeout_ms": map[string]any{"type": "integer"},
				},
				"required": []string{"code"},
			},
		},
	}
	if rawGW, err := json.Marshal(gwTools); err == nil {
		gatewayTokens = (len(rawGW) + 3) / 4
	}

	allTools := g.index.AllTools()
	if len(allTools) > 0 {
		classicPayloads := make([]map[string]any, 0, len(allTools))
		for _, t := range allTools {
			classicPayloads = append(classicPayloads, map[string]any{
				"name":        t.FullName,
				"description": t.Description,
				"inputSchema": t.InputSchema,
			})
		}
		if rawClassic, err := json.Marshal(classicPayloads); err == nil {
			classicTokens = (len(rawClassic) + 3) / 4
		}
	}
	return classicTokens, gatewayTokens
}

func (g *Gateway) recordTelemetry(ctx context.Context, tool string, wallMS float64, rpcs, cacheHits, blobOffloads int, err error) {
	if g.telemetry == nil {
		return
	}
	classicTok, gwTok := g.EstimateTokenFootprint()
	ev := telemetry.Event{
		Timestamp:           time.Now().UTC(),
		Tool:                tool,
		WallMS:              wallMS,
		UpstreamRPCs:        rpcs,
		CacheHits:           cacheHits,
		BlobOffloads:        blobOffloads,
		ClassicSchemaTokens: classicTok,
		GatewaySchemaTokens: gwTok,
	}
	if err != nil {
		ev.Error = g.RedactString(err.Error())
	}
	_ = g.telemetry.Record(ctx, ev)
}

// Pool returns the underlying persistent upstream connection pool.
func (g *Gateway) Pool() *upstream.Pool { return g.pool }

// Cache returns the read-only TTL response cache.
func (g *Gateway) Cache() *cache.ResponseCache { return g.cache }

// Blobs returns the SHA-256-verified content-addressed blob store.
func (g *Gateway) Blobs() *blobs.Store { return g.blobs }

// Index returns the pure-Go BM25 tool & resource index.
func (g *Gateway) Index() *index.Index { return g.index }

// Policy returns the active tool authorization policy engine.
func (g *Gateway) Policy() *policy.Engine {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.policy
}

// Telemetry returns the append-only JSONL telemetry store.
func (g *Gateway) Telemetry() *telemetry.Store { return g.telemetry }

// Manifest returns a snapshot of the active gateway manifest.
func (g *Gateway) Manifest() *manifest.Manifest {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.manifest
}

// GlobalReadOnly reports whether global read-only mode is enforced.
func (g *Gateway) GlobalReadOnly() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.globalReadOnly || g.policy.IsReadOnly()
}

// Close shuts down the upstream pool and owned telemetry store cleanly.
func (g *Gateway) Close() error {
	var closeErr error
	g.closeOnce.Do(func() {
		var errs []error
		if g.pool != nil {
			if err := g.pool.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if g.ownsTelemetry && g.telemetry != nil {
			if err := g.telemetry.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		closeErr = errors.Join(errs...)
	})
	return closeErr
}

func (g *Gateway) hasServer(name string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, ok := g.manifest.UpstreamServers[name]
	return ok
}

func (g *Gateway) sortedServerNames() []string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	names := make([]string, 0, len(g.manifest.UpstreamServers))
	for name := range g.manifest.UpstreamServers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (g *Gateway) serverConfig(server string) (manifest.UpstreamServer, *manifest.Manifest, *policy.Engine, *policy.Redactor, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	srv, ok := g.manifest.UpstreamServers[server]
	if !ok || srv == nil {
		return manifest.UpstreamServer{}, g.manifest, g.policy, g.redactor, fmt.Errorf("%w: %q", upstream.ErrUnknownServer, server)
	}
	return *srv, g.manifest, g.policy, g.redactor, nil
}

func (g *Gateway) effectiveSandboxTimeout(reqTimeoutMS int) time.Duration {
	if reqTimeoutMS > 0 {
		if reqTimeoutMS > maxSandboxTimeoutMS {
			reqTimeoutMS = maxSandboxTimeoutMS
		}
		return time.Duration(reqTimeoutMS) * time.Millisecond
	}
	g.mu.RLock()
	d := g.manifest.Gateway.SandboxTimeout.Duration()
	g.mu.RUnlock()
	if d <= 0 {
		return manifest.DefaultSandboxTimeout
	}
	return d
}

func cloneManifest(src *manifest.Manifest) *manifest.Manifest {
	if src == nil {
		return nil
	}
	cp := *src
	if src.UpstreamServers != nil {
		cp.UpstreamServers = make(map[string]*manifest.UpstreamServer, len(src.UpstreamServers))
		for k, v := range src.UpstreamServers {
			if v == nil {
				continue
			}
			srvCopy := *v
			if len(v.Command) > 0 {
				srvCopy.Command = append(manifest.CommandList(nil), v.Command...)
			}
			if len(v.Args) > 0 {
				srvCopy.Args = append([]string(nil), v.Args...)
			}
			if len(v.Env) > 0 {
				srvCopy.Env = make(map[string]string, len(v.Env))
				for ek, ev := range v.Env {
					srvCopy.Env[ek] = ev
				}
			}
			if len(v.Headers) > 0 {
				srvCopy.Headers = make(map[string]string, len(v.Headers))
				for hk, hv := range v.Headers {
					srvCopy.Headers[hk] = hv
				}
			}
			if v.Auth != nil {
				authCopy := *v.Auth
				if len(v.Auth.Scopes) > 0 {
					authCopy.Scopes = append([]string(nil), v.Auth.Scopes...)
				}
				srvCopy.Auth = &authCopy
			}
			if v.MaxRestarts != nil {
				mr := *v.MaxRestarts
				srvCopy.MaxRestarts = &mr
			}
			if len(v.ReadOnlyTools) > 0 {
				srvCopy.ReadOnlyTools = append([]string(nil), v.ReadOnlyTools...)
			}
			if len(v.MutatingTools) > 0 {
				srvCopy.MutatingTools = append([]string(nil), v.MutatingTools...)
			}
			if len(v.DenyTools) > 0 {
				srvCopy.DenyTools = append([]string(nil), v.DenyTools...)
			}
			cp.UpstreamServers[k] = &srvCopy
		}
	}
	if len(src.Policy.RedactPatterns) > 0 {
		cp.Policy.RedactPatterns = append([]string(nil), src.Policy.RedactPatterns...)
	}
	return &cp
}

func elapsedMS(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}
