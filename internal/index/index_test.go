package index

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/alexrios/mcp-gateway/internal/manifest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func boolPtr(b bool) *bool { return &b }

func TestIndexAutoClassificationAndTSStubs(t *testing.T) {
	t.Parallel()

	idx := New()
	idx.ConfigureFromManifest(&manifest.Manifest{
		UpstreamServers: map[string]*manifest.UpstreamServer{
			"kinocut": {
				ReadOnlyTools: []string{"custom_probe"},
			},
		},
	})

	idx.UpsertServerTools("kinocut", []*mcp.Tool{
		{
			Name:        "list_operations",
			Description: "List available video editing operations by family.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"family": map[string]any{"type": "string"},
					"query":  map[string]any{"type": "string"},
				},
			},
		},
		{
			Name:        "custom_probe",
			Description: "Custom read-only probe overridden via manifest.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path": map[string]any{"type": "string"},
				},
				"required": []any{"path"},
			},
		},
		{
			Name:        "render_clip",
			Description: "Render a clip to disk.",
			Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)},
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"output": map[string]any{"type": "string"},
					"fps":    map[string]any{"type": "integer"},
				},
				"required": []any{"output"},
			},
		},
	})

	idx.UpsertServerTools("github", []*mcp.Tool{
		{
			Name:        "github__list_issues",
			Description: "List GitHub issues for a repository.",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"repo": map[string]any{"type": "string"},
				},
			},
		},
		{
			Name:        "create_issue",
			Description: "Create a new GitHub issue.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"repo":  map[string]any{"type": "string"},
					"title": map[string]any{"type": "string"},
				},
				"required": []any{"repo", "title"},
			},
		},
	})

	// Check normalized tool lookup (both bare and legacy server__ prefixed).
	listOps, ok := idx.GetTool("kinocut", "list_operations")
	if !ok || !listOps.ReadOnly || listOps.FullName != "kinocut.list_operations" {
		t.Fatalf("unexpected kinocut.list_operations: ok=%v entry=%+v", ok, listOps)
	}
	if !strings.Contains(listOps.TSStub, "kinocut.list_operations({family?: string, query?: string}) // [read-only]") {
		t.Fatalf("unexpected TSStub: %q", listOps.TSStub)
	}

	probe, ok := idx.GetTool("kinocut", "custom_probe")
	if !ok || !probe.ReadOnly {
		t.Fatalf("manifest read_only_tools override failed: %+v", probe)
	}
	if !strings.Contains(probe.TSStub, "kinocut.custom_probe({path: string}) // [read-only]") {
		t.Fatalf("unexpected probe TSStub: %q", probe.TSStub)
	}

	render, ok := idx.GetTool("kinocut", "render_clip")
	if !ok || render.ReadOnly || !render.Destructive {
		t.Fatalf("expected destructive non-readonly render_clip: %+v", render)
	}
	if !strings.Contains(render.TSStub, "kinocut.render_clip({output: string, fps?: number}) // [destructive]") {
		t.Fatalf("unexpected render TSStub: %q", render.TSStub)
	}

	ghList, ok := idx.GetTool("github", "github__list_issues")
	if !ok || ghList.Name != "list_issues" || ghList.FullName != "github.list_issues" || !ghList.ReadOnly {
		t.Fatalf("legacy prefix stripping failed: ok=%v entry=%+v", ok, ghList)
	}
	ghCreate, ok := idx.GetTool("github", "create_issue")
	if !ok || ghCreate.ReadOnly || !strings.Contains(ghCreate.TSStub, "[mutating]") {
		t.Fatalf("expected mutating create_issue: %+v", ghCreate)
	}

	stats := idx.Stats()
	if stats.Servers != 2 || stats.Tools != 5 || stats.Resources != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestIndexBM25SearchDiacriticsAndServerFilter(t *testing.T) {
	t.Parallel()

	idx := New()
	idx.UpsertServerTools("github", []*mcp.Tool{
		{
			Name:        "list_issues",
			Description: "List open GitHub issues and bug reports.",
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		},
	})
	idx.UpsertServerTools("stt", []*mcp.Tool{
		{
			Name:        "transcribe",
			Description: "Transcrição de áudio em português com identificação de locutores.",
		},
	})
	idx.UpsertServerResources("sre_kb", []*mcp.Resource{
		{
			URI:         "skill://sre-playbooks/auth-service/SKILL.md",
			Name:        "auth-service-runbook",
			Description: "Playbook de mitigação P0 para corrupção de banco no auth-service.",
			MIMEType:    "text/markdown",
		},
	})

	// Accent-insensitive PT-BR query (ASCII query matching accented description).
	hits := idx.Search("transcricao audio", "", 5)
	if len(hits) == 0 || hits[0].Server != "stt" || hits[0].Name != "transcribe" {
		t.Fatalf("expected stt.transcribe top hit for PT-BR ASCII query, got %+v", hits)
	}

	// NFD decomposed accents in query matching precomposed accents in resource description.
	nfdQuery := "mitigac\u0327a\u0303o corrupc\u0327a\u0303o"
	resHits := idx.Search(nfdQuery, "", 5)
	if len(resHits) == 0 || resHits[0].Kind != "resource" || resHits[0].Server != "sre_kb" {
		t.Fatalf("expected sre_kb resource hit for NFD accented query, got %+v", resHits)
	}

	// Server filter restricts results cleanly.
	filtered := idx.Search("*", "github", 10)
	if len(filtered) != 1 || filtered[0].Server != "github" {
		t.Fatalf("serverFilter failed: %+v", filtered)
	}

	// Prefix query ("issue" matches "issues").
	prefHits := idx.Search("issue", "", 5)
	if len(prefHits) == 0 || prefHits[0].FullName != "github.list_issues" {
		t.Fatalf("expected github.list_issues for prefix query 'issue', got %+v", prefHits)
	}
}

func TestDescriptionsStrictlyO1(t *testing.T) {
	t.Parallel()

	searchDesc := BuildSearchToolsDescription()
	execDesc := BuildExecuteDescription()
	combinedWords := len(strings.Fields(searchDesc)) + len(strings.Fields(execDesc))
	combinedChars := len(searchDesc) + len(execDesc)

	// ~250-350 tokens max -> well under 1800 chars / 300 words, and invariant to index size.
	if combinedChars == 0 || combinedChars > 1800 || combinedWords > 300 {
		t.Fatalf("O(1) descriptions out of bounds: words=%d chars=%d", combinedWords, combinedChars)
	}

	// Verify indexing 500 tools does not alter description sizes.
	idx := New()
	tools := make([]*mcp.Tool, 500)
	for i := range 500 {
		tools[i] = &mcp.Tool{
			Name:        fmt.Sprintf("list_item_%d", i),
			Description: fmt.Sprintf("List item %d from server", i),
		}
	}
	idx.UpsertServerTools("mega", tools)
	if BuildSearchToolsDescription() != searchDesc || BuildExecuteDescription() != execDesc {
		t.Fatalf("tool descriptions must remain strictly O(1) regardless of indexed tool count")
	}
}

func TestIndexConcurrentUpsertAndSearchRace(t *testing.T) {
	t.Parallel()

	idx := New()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			srv := fmt.Sprintf("srv_%d", id%3)
			idx.UpsertServerTools(srv, []*mcp.Tool{
				{Name: "list_items", Description: "List items"},
				{Name: "update_item", Description: "Update item"},
			})
		}(i)
		go func() {
			defer wg.Done()
			_ = idx.Search("list items", "", 5)
			_ = idx.Stats()
		}()
	}
	wg.Wait()
}
