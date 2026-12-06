package upstream

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ErrUnknownTool is returned when a requested tool does not exist in the mock backend.
var ErrUnknownTool = errors.New("upstream mock: unknown tool")

// ErrUnknownResource is returned when a requested resource URI does not exist in the mock backend.
var ErrUnknownResource = errors.New("upstream mock: resource not found")

// ResourceMeta describes an upstream MCP resource aggregated across servers.
type ResourceMeta struct {
	Server      string `json:"server"`
	URI         string `json:"uri"`
	Name        string `json:"name"`
	Description string `json:"description"`
	MimeType    string `json:"mime_type"`
	SHA256      string `json:"sha256,omitempty"`
	SizeBytes   int64  `json:"size_bytes,omitempty"`
}

// MockToolHandler handles custom mock tool invocations injected by tests.
type MockToolHandler func(ctx context.Context, args map[string]any) (*mcp.CallToolResult, error)

type mockResourceFixture struct {
	server      string
	name        string
	uri         string
	mimeType    string
	description string
	content     string
	sha256      string
	sizeBytes   int64
}

// MockBackend provides deterministic, race-safe in-memory upstream fixtures matching the
// reference SRE handoff suite (github, linear, prometheus, slack, sre_kb), plus test hooks
// for digest tampering, latency injection, and error injection.
type MockBackend struct {
	mu              sync.RWMutex
	fixtures        []mockResourceFixture
	tamperedContent map[string][]byte
	toolDelays      map[string]time.Duration
	toolErrors      map[string]error
	resourceErrors  map[string]error
	customHandlers  map[string]MockToolHandler
}

// NewMockBackend constructs a deterministic MockBackend with exact reference fixtures and digests.
func NewMockBackend() *MockBackend {
	openAPIContent := `{"openapi":"3.1.0","paths":{"/orders":{"post":{"responses":{"201":"Created","400":"Missing customerId","401":"Unauthorized"}}}}}`

	rawFixtures := []mockResourceFixture{
		{
			server:      "sre_kb",
			name:        "auth-service-runbook",
			uri:         "skill://sre-playbooks/auth-service/SKILL.md",
			mimeType:    "text/markdown",
			description: "Playbook de mitigacao P0 para falhas JWT, corrupcao de banco e latencia no auth-service.",
			content: "---\nname: auth-service-runbook\ndescription: Mitigacao P0 para auth-service\n---\n" +
				"# Procedimento P0: auth-service\n" +
				"1. Se houver `database corruption` ou perda parcial de escrita no cluster `sa-east-1a`, " +
				"isole a replica primaria com `kubectl drain`.\n" +
				"2. Promova o standby via `pg_ctl promote` e invalide o pool Redis.\n" +
				"3. Atualize a task bloqueada no Linear para `in_progress` e notifique `#sre-war-room`.",
		},
		{
			server:      "sre_kb",
			name:        "payment-gateway-runbook",
			uri:         "skill://sre-playbooks/payment-gateway/SKILL.md",
			mimeType:    "text/markdown",
			description: "Playbook de failover para timeouts de adquirente no payment-gateway.",
			content: "---\nname: payment-gateway-runbook\ndescription: Failover para payment-gateway\n---\n" +
				"# Procedimento P0: payment-gateway\n" +
				"1. Redirecione o trafego PIX/Cartao para o provedor secundario.\n" +
				"2. Pause o worker de retry exponencial por 15 minutos.",
		},
		{
			server:      "sre_kb",
			name:        "search-indexer-runbook",
			uri:         "skill://sre-playbooks/search-indexer/SKILL.md",
			mimeType:    "text/markdown",
			description: "Playbook de reconstrucao de shards Elasticsearch para o search-indexer.",
			content: "---\nname: search-indexer-runbook\ndescription: Reindexacao de shards\n---\n" +
				"# Procedimento: search-indexer\n" +
				"1. Reduza o refresh_interval para 30s e aloque replicas extras.",
		},
		{
			server:      "github",
			name:        "orders-v2-openapi",
			uri:         "resource://openapi/core-platform/orders-v2.json",
			mimeType:    "application/json",
			description: "Especificacao OpenAPI 3.1 do endpoint POST /orders.",
			content:     openAPIContent,
		},
	}

	for i := range rawFixtures {
		b := []byte(rawFixtures[i].content)
		sum := sha256.Sum256(b)
		rawFixtures[i].sha256 = hex.EncodeToString(sum[:])
		rawFixtures[i].sizeBytes = int64(len(b))
	}

	return &MockBackend{
		fixtures:        rawFixtures,
		tamperedContent: make(map[string][]byte),
		toolDelays:      make(map[string]time.Duration),
		toolErrors:      make(map[string]error),
		resourceErrors:  make(map[string]error),
		customHandlers:  make(map[string]MockToolHandler),
	}
}

// TamperResource causes ReadResource(uri) to return tamperedContent while metadata
// continues advertising the original SHA-256 digest.
func (m *MockBackend) TamperResource(uri string, tamperedContent []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(tamperedContent))
	copy(cp, tamperedContent)
	m.tamperedContent[uri] = cp
}

// ResetTamper removes any tampered override for uri.
func (m *MockBackend) ResetTamper(uri string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tamperedContent, uri)
}

// SetToolDelay injects artificial latency (respecting ctx cancellation) for toolName.
func (m *MockBackend) SetToolDelay(toolName string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d <= 0 {
		delete(m.toolDelays, toolName)
		return
	}
	m.toolDelays[toolName] = d
}

// SetToolError injects an error returned when toolName is invoked. Pass nil to clear.
func (m *MockBackend) SetToolError(toolName string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err == nil {
		delete(m.toolErrors, toolName)
		return
	}
	m.toolErrors[toolName] = err
}

// SetResourceError injects an error returned when uri is read. Pass nil to clear.
func (m *MockBackend) SetResourceError(uri string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err == nil {
		delete(m.resourceErrors, uri)
		return
	}
	m.resourceErrors[uri] = err
}

// RegisterToolHandler registers a custom handler for a mock tool name.
func (m *MockBackend) RegisterToolHandler(toolName string, fn MockToolHandler) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if fn == nil {
		delete(m.customHandlers, toolName)
		return
	}
	m.customHandlers[toolName] = fn
}

// CallTool executes a mock MCP tool call and returns an MCP CallToolResult
// with both StructuredContent and JSON TextContent populated.
func (m *MockBackend) CallTool(ctx context.Context, server, toolName string, args map[string]any) (*mcp.CallToolResult, error) {
	canonical := canonicalMockToolName(server, toolName)

	m.mu.RLock()
	delay := m.toolDelays[toolName]
	if delay == 0 {
		delay = m.toolDelays[canonical]
	}
	injectedErr := m.toolErrors[toolName]
	if injectedErr == nil {
		injectedErr = m.toolErrors[canonical]
	}
	custom := m.customHandlers[toolName]
	if custom == nil {
		custom = m.customHandlers[canonical]
	}
	m.mu.RUnlock()

	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if injectedErr != nil {
		return nil, injectedErr
	}
	if custom != nil {
		return custom(ctx, args)
	}

	var rows []map[string]any
	switch canonical {
	case "github__list_issues":
		repo := stringArg(args, "repo", "core-platform")
		rows = []map[string]any{
			{
				"id":             1015,
				"repo":           repo,
				"service":        "auth-service",
				"priority":       "P0",
				"state":          "open",
				"comments_count": 8,
				"body":           "CRITICAL: Customer reports database corruption and write loss on auth-service primary.",
			},
			{
				"id":             1022,
				"repo":           repo,
				"service":        "search-indexer",
				"priority":       "P2",
				"state":          "open",
				"comments_count": 2,
				"body":           "Minor latency on shard rebalance.",
			},
		}

	case "linear__list_tasks":
		team := stringArg(args, "team", "platform")
		rows = []map[string]any{
			{
				"task_id":         "LIN-215",
				"team":            team,
				"service":         "auth-service",
				"status":          "blocked",
				"priority":        "P0",
				"github_issue_id": 1015,
			},
			{
				"task_id":         "LIN-222",
				"team":            team,
				"service":         "search-indexer",
				"status":          "todo",
				"priority":        "P2",
				"github_issue_id": 1022,
			},
		}

	case "prometheus__list_alerts":
		env := stringArg(args, "env", "prod")
		rows = []map[string]any{
			{
				"alert_id":   "ALR-510",
				"env":        env,
				"service":    "auth-service",
				"severity":   "critical",
				"latency_ms": 532.5,
				"firing":     1,
			},
			{
				"alert_id":   "ALR-518",
				"env":        env,
				"service":    "search-indexer",
				"severity":   "info",
				"latency_ms": 125.0,
				"firing":     0,
			},
		}

	case "linear__update_task_status", "slack__post_message":
		argsCopy := make(map[string]any, len(args))
		for k, v := range args {
			argsCopy[k] = v
		}
		rows = []map[string]any{
			{
				"status": "ok",
				"tool":   canonical,
				"args":   argsCopy,
			},
		}

	default:
		return nil, fmt.Errorf("%w: server=%q tool=%q", ErrUnknownTool, server, toolName)
	}

	rawJSON, err := json.Marshal(rows)
	if err != nil {
		return nil, fmt.Errorf("upstream mock: marshal rows: %w", err)
	}

	structured := make([]any, len(rows))
	for i, r := range rows {
		structured[i] = r
	}

	return &mcp.CallToolResult{
		StructuredContent: structured,
		Content: []mcp.Content{
			&mcp.TextContent{Text: string(rawJSON)},
		},
	}, nil
}

// ListTools returns realistic deterministic MCP tool descriptors for the named mock server,
// with ToolAnnotations.ReadOnlyHint populated so mock mode behaves identically to live mode.
func (m *MockBackend) ListTools(server string) []*mcp.Tool {
	switch server {
	case "github":
		return []*mcp.Tool{
			{
				Name:        "list_issues",
				Description: "List GitHub issues for a repository.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"repo":  map[string]any{"type": "string", "description": "Repository name (default: core-platform)"},
						"state": map[string]any{"type": "string", "enum": []any{"open", "closed", "all"}},
					},
				},
				Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
			},
		}
	case "linear":
		return []*mcp.Tool{
			{
				Name:        "list_tasks",
				Description: "List Linear tasks for an engineering team.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"team": map[string]any{"type": "string", "description": "Team key (default: platform)"},
					},
				},
				Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
			},
			{
				Name:        "update_task_status",
				Description: "Update the workflow status of one or more Linear tasks.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"task_ids": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Linear task IDs to update"},
						"status":   map[string]any{"type": "string", "description": "Target status (e.g. in_progress, done)"},
						"team":     map[string]any{"type": "string", "description": "Team key"},
					},
					"required": []any{"task_ids", "status"},
				},
				Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false},
			},
		}
	case "prometheus":
		return []*mcp.Tool{
			{
				Name:        "list_alerts",
				Description: "List active Prometheus alerts for an environment.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"env": map[string]any{"type": "string", "description": "Target environment (default: prod)"},
					},
				},
				Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
			},
		}
	case "slack":
		return []*mcp.Tool{
			{
				Name:        "post_message",
				Description: "Post a notification message to a Slack channel.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"channel": map[string]any{"type": "string", "description": "Target Slack channel (e.g. #sre-war-room)"},
						"text":    map[string]any{"type": "string", "description": "Message body"},
						"tasks":   map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Related task IDs"},
					},
					"required": []any{"channel", "text"},
				},
				Annotations: &mcp.ToolAnnotations{ReadOnlyHint: false},
			},
		}
	case "sre_kb":
		return nil
	default:
		return nil
	}
}

// ListResources returns deterministic MCP resource descriptors for server.
func (m *MockBackend) ListResources(server string) []*mcp.Resource {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var out []*mcp.Resource
	for _, f := range m.fixtures {
		if server != "" && f.server != server {
			continue
		}
		out = append(out, &mcp.Resource{
			URI:         f.uri,
			Name:        f.name,
			Description: f.description,
			MIMEType:    f.mimeType,
			Size:        f.sizeBytes,
		})
	}
	return out
}

// ResourceMetas returns ResourceMeta entries for server (or all mock servers when server is empty).
func (m *MockBackend) ResourceMetas(server string) []ResourceMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var out []ResourceMeta
	for _, f := range m.fixtures {
		if server != "" && f.server != server {
			continue
		}
		out = append(out, ResourceMeta{
			Server:      f.server,
			URI:         f.uri,
			Name:        f.name,
			Description: f.description,
			MimeType:    f.mimeType,
			SHA256:      f.sha256,
			SizeBytes:   f.sizeBytes,
		})
	}
	return out
}

// ReadResource returns the raw bytes and MIME type for uri (applying tamper/error test hooks if set).
func (m *MockBackend) ReadResource(ctx context.Context, server, uri string) ([]byte, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if err := m.resourceErrors[uri]; err != nil {
		return nil, "", err
	}
	for _, f := range m.fixtures {
		if f.uri != uri {
			continue
		}
		if server != "" && f.server != server {
			continue
		}
		if tampered, ok := m.tamperedContent[uri]; ok {
			cp := make([]byte, len(tampered))
			copy(cp, tampered)
			return cp, f.mimeType, nil
		}
		return []byte(f.content), f.mimeType, nil
	}
	return nil, "", fmt.Errorf("%w: %s", ErrUnknownResource, uri)
}

func canonicalMockToolName(server, toolName string) string {
	if strings.Contains(toolName, "__") || server == "" {
		return toolName
	}
	return server + "__" + toolName
}

func stringArg(args map[string]any, key, def string) string {
	if args == nil {
		return def
	}
	v, ok := args[key]
	if !ok || v == nil {
		return def
	}
	s := strings.TrimSpace(fmt.Sprint(v))
	if s == "" {
		return def
	}
	return s
}
