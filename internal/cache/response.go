package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

// CacheStats reports operational counters and occupancy of ResponseCache.
type CacheStats struct {
	Hits          int64 `json:"hits"`
	Misses        int64 `json:"misses"`
	Evictions     int64 `json:"evictions"`
	Entries       int   `json:"entries"`
	ActiveServers int   `json:"active_servers"`
}

// Option configures a ResponseCache.
type Option func(*ResponseCache)

// WithClock overrides the time source used for TTL evaluation (useful for deterministic tests).
func WithClock(now func() time.Time) Option {
	return func(c *ResponseCache) {
		if now != nil {
			c.now = now
		}
	}
}

type cacheEntry struct {
	val       any
	loadedAt  time.Time
	expiresAt time.Time
}

type loadResult struct {
	val any
	hit bool
}

// ResponseCache is a thread-safe, TTL-bound, singleflight-deduplicated in-memory cache
// for read-only MCP tool responses keyed by (server, tool, canonicalArgsHash).
type ResponseCache struct {
	mu        sync.RWMutex
	servers   map[string]map[string]*cacheEntry // server -> (tool + "\x00" + argsHash) -> entry
	serverGen map[string]uint64
	allGen    uint64

	sf singleflight.Group

	hits      atomic.Int64
	misses    atomic.Int64
	evictions atomic.Int64

	now func() time.Time
}

// NewResponseCache initializes a new ResponseCache.
func NewResponseCache(opts ...Option) *ResponseCache {
	c := &ResponseCache{
		servers:   make(map[string]map[string]*cacheEntry),
		serverGen: make(map[string]uint64),
		now:       time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// CanonicalArgsKey deterministically hashes tool arguments into a SHA-256 hex digest.
// Go's encoding/json sorts map keys lexicographically at every nesting level.
// nil and empty maps normalize identically to "{}".
func CanonicalArgsKey(args map[string]any) (string, error) {
	if len(args) == 0 {
		sum := sha256.Sum256([]byte("{}"))
		return hex.EncodeToString(sum[:]), nil
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return "", fmt.Errorf("cache: marshal canonical args: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func entrySubKey(tool, argsHash string) string {
	return tool + "\x00" + argsHash
}

func sfCompositeKey(server, subKey string) string {
	return server + "\x00" + subKey
}

// EnsureLoaded returns the cached value for (server, tool, argsHash) when fresh,
// or coordinates a singleflight fetch on a miss/expiry so N concurrent callers
// trigger exactly 1 upstream fetcher invocation.
// Returned values are defensively deep-copied so callers cannot mutate cached data.
func (c *ResponseCache) EnsureLoaded(
	ctx context.Context,
	server, tool, argsHash string,
	ttl time.Duration,
	fetcher func(context.Context) (any, error),
) (val any, hit bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	if ttl <= 0 {
		c.misses.Add(1)
		fetched, err := fetcher(ctx)
		if err != nil {
			return nil, false, err
		}
		return cloneValue(fetched), false, nil
	}

	subKey := entrySubKey(tool, argsHash)
	sfKey := sfCompositeKey(server, subKey)
	now := c.now()

	// Fast path: check fresh cache entry under read lock.
	c.mu.RLock()
	if entries, ok := c.servers[server]; ok {
		if entry, exists := entries[subKey]; exists && now.Before(entry.expiresAt) {
			cp := cloneValue(entry.val)
			c.mu.RUnlock()
			c.hits.Add(1)
			return cp, true, nil
		}
	}
	c.mu.RUnlock()

	// Slow path: singleflight coalesced fetch.
	ch := c.sf.DoChan(sfKey, func() (any, error) {
		nowCheck := c.now()
		c.mu.RLock()
		if entries, ok := c.servers[server]; ok {
			if existing, exists := entries[subKey]; exists && nowCheck.Before(existing.expiresAt) {
				cp := cloneValue(existing.val)
				c.mu.RUnlock()
				c.hits.Add(1)
				return loadResult{val: cp, hit: true}, nil
			}
		}
		sGen := c.serverGen[server]
		aGen := c.allGen
		c.mu.RUnlock()

		c.misses.Add(1)

		fetched, err := fetcher(ctx)
		if err != nil {
			return nil, err
		}

		stored := cloneValue(fetched)
		loadedAt := c.now()

		c.mu.Lock()
		if c.serverGen[server] == sGen && c.allGen == aGen {
			entries, ok := c.servers[server]
			if !ok {
				entries = make(map[string]*cacheEntry)
				c.servers[server] = entries
			}
			entries[subKey] = &cacheEntry{
				val:       stored,
				loadedAt:  loadedAt,
				expiresAt: loadedAt.Add(ttl),
			}
		}
		c.mu.Unlock()

		return loadResult{val: stored, hit: false}, nil
	})

	select {
	case <-ctx.Done():
		return nil, false, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, false, res.Err
		}
		lr := res.Val.(loadResult)
		// Independent copy per caller so coalesced waiters cannot mutate shared values.
		return cloneValue(lr.val), lr.hit, nil
	}
}

// InvalidateServer evicts all cached entries belonging to server while preserving
// all other servers untouched. Returns the number of evicted entries.
func (c *ResponseCache) InvalidateServer(server string) int {
	c.mu.Lock()
	c.serverGen[server]++
	var evicted int
	var keysToForget []string
	if entries, ok := c.servers[server]; ok {
		evicted = len(entries)
		keysToForget = make([]string, 0, evicted)
		for subKey := range entries {
			keysToForget = append(keysToForget, sfCompositeKey(server, subKey))
		}
		delete(c.servers, server)
		c.evictions.Add(int64(evicted))
	}
	c.mu.Unlock()

	for _, sfKey := range keysToForget {
		c.sf.Forget(sfKey)
	}
	return evicted
}

// InvalidateAll evicts every cached entry across all servers.
// Returns the total number of evicted entries.
func (c *ResponseCache) InvalidateAll() int {
	c.mu.Lock()
	c.allGen++
	var evicted int
	var keysToForget []string
	for server, entries := range c.servers {
		c.serverGen[server]++
		evicted += len(entries)
		for subKey := range entries {
			keysToForget = append(keysToForget, sfCompositeKey(server, subKey))
		}
	}
	clear(c.servers)
	if evicted > 0 {
		c.evictions.Add(int64(evicted))
	}
	c.mu.Unlock()

	for _, sfKey := range keysToForget {
		c.sf.Forget(sfKey)
	}
	return evicted
}

// Stats returns a point-in-time snapshot of cache counters and occupancy.
func (c *ResponseCache) Stats() CacheStats {
	c.mu.RLock()
	activeServers := len(c.servers)
	entries := 0
	for _, m := range c.servers {
		entries += len(m)
	}
	c.mu.RUnlock()

	return CacheStats{
		Hits:          c.hits.Load(),
		Misses:        c.misses.Load(),
		Evictions:     c.evictions.Load(),
		Entries:       entries,
		ActiveServers: activeServers,
	}
}

func cloneValue(v any) any {
	switch val := v.(type) {
	case map[string]any:
		if val == nil {
			return nil
		}
		cp := make(map[string]any, len(val))
		for k, elem := range val {
			cp[k] = cloneValue(elem)
		}
		return cp
	case []any:
		if val == nil {
			return nil
		}
		cp := make([]any, len(val))
		for i, elem := range val {
			cp[i] = cloneValue(elem)
		}
		return cp
	case []map[string]any:
		if val == nil {
			return nil
		}
		cp := make([]map[string]any, len(val))
		for i, elem := range val {
			cp[i] = cloneValue(elem).(map[string]any)
		}
		return cp
	case []string:
		if val == nil {
			return nil
		}
		cp := make([]string, len(val))
		copy(cp, val)
		return cp
	case []byte:
		if val == nil {
			return nil
		}
		cp := make([]byte, len(val))
		copy(cp, val)
		return cp
	default:
		return val
	}
}
