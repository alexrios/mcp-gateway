package policy

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/alexrios/mcp-gateway/internal/manifest"
)

var (
	// ErrToolDenied is returned when a tool or server is explicitly forbidden by policy.
	ErrToolDenied = errors.New("policy: tool denied")
	// ErrActionDenied is an alias for ErrToolDenied.
	ErrActionDenied = ErrToolDenied
	// ErrReadOnlyMode is returned when a mutating tool is attempted in global read-only mode.
	ErrReadOnlyMode = errors.New("policy: mutations blocked in read-only mode")
	// ErrDryRunOnly is returned when a dry_run_only tool is invoked without dry_run=true.
	ErrDryRunOnly = errors.New("policy: tool requires dry_run mode")
	// ErrInvalidPolicy is returned when a server or default policy declares an unrecognized mode.
	ErrInvalidPolicy = errors.New("policy: unrecognized policy mode")
	// ErrPathTraversal is returned when a path attempts to escape its confined base directory.
	ErrPathTraversal = errors.New("policy: path traversal or symlink escape rejected")
)

// ViolationError is a structured authorization failure suitable for MCP error payloads.
type ViolationError struct {
	Server string `json:"server"`
	Tool   string `json:"tool"`
	Policy string `json:"policy"`
	Reason string `json:"reason"`
	Err    error  `json:"-"`
}

// Error formats the policy violation without leaking sensitive arguments.
func (e *ViolationError) Error() string {
	return fmt.Sprintf("%s (server=%s tool=%s policy=%s): %s", e.Err.Error(), e.Server, e.Tool, e.Policy, e.Reason)
}

// Unwrap allows callers to match sentinel policy errors with errors.Is.
func (e *ViolationError) Unwrap() error {
	return e.Err
}

// Engine evaluates tool authorization rules.
type Engine struct {
	cfg manifest.PolicyConfig
}

// NewEngine constructs a policy Engine from a manifest PolicyConfig.
func NewEngine(cfg manifest.PolicyConfig) *Engine {
	cp := cfg
	if len(cfg.RedactPatterns) > 0 {
		cp.RedactPatterns = append([]string(nil), cfg.RedactPatterns...)
	}
	return &Engine{cfg: cp}
}

// IsReadOnly reports whether global read-only mode is enabled in the policy config.
func (e *Engine) IsReadOnly() bool {
	if e == nil {
		return false
	}
	return e.cfg.ReadOnly
}

// EvaluateTool checks whether invoking toolName on server is permitted given
// its read-only classification, server configuration, global read-only flag, and dryRun flag.
//
// Rules:
//  1. Denies (ErrToolDenied) if toolName is listed in srvCfg.DenyTools or effective policy is "deny".
//  2. Read-only tools are permitted unless explicitly denied above.
//  3. For non-read-only (mutating) tools:
//     - Blocks with ErrReadOnlyMode when !dryRun and (globalReadOnly || e.IsReadOnly()).
//     - Blocks with ErrDryRunOnly when !dryRun and effective policy is "dry_run_only".
func (e *Engine) EvaluateTool(
	server, toolName string,
	isReadOnly bool,
	srvCfg manifest.UpstreamServer,
	globalReadOnly, dryRun bool,
) error {
	if isDeniedTool(server, toolName, srvCfg.DenyTools) {
		return &ViolationError{
			Server: server,
			Tool:   toolName,
			Policy: "deny",
			Reason: "tool is listed in server deny_tools",
			Err:    ErrToolDenied,
		}
	}

	pol := strings.ToLower(strings.TrimSpace(srvCfg.Policy))
	if pol == "" && e != nil {
		pol = strings.ToLower(strings.TrimSpace(e.cfg.DefaultAction))
	}
	if pol == "" {
		pol = "allow"
	}

	switch pol {
	case "deny":
		return &ViolationError{
			Server: server,
			Tool:   toolName,
			Policy: pol,
			Reason: "server policy denies tool execution",
			Err:    ErrToolDenied,
		}
	case "allow", "dry_run_only":
	default:
		return &ViolationError{
			Server: server,
			Tool:   toolName,
			Policy: pol,
			Reason: fmt.Sprintf("unsupported policy %q (expected allow, deny, or dry_run_only)", pol),
			Err:    ErrInvalidPolicy,
		}
	}

	if isReadOnly {
		return nil
	}

	readOnly := globalReadOnly || e.IsReadOnly()
	if readOnly && !dryRun {
		return &ViolationError{
			Server: server,
			Tool:   toolName,
			Policy: pol,
			Reason: "gateway is running in read-only mode; only dry_run=true is permitted for mutations",
			Err:    ErrReadOnlyMode,
		}
	}

	if pol == "dry_run_only" && !dryRun {
		return &ViolationError{
			Server: server,
			Tool:   toolName,
			Policy: pol,
			Reason: "mutating tool may only execute with dry_run=true",
			Err:    ErrDryRunOnly,
		}
	}

	return nil
}

func isDeniedTool(server, toolName string, denyTools []string) bool {
	if len(denyTools) == 0 {
		return false
	}
	normTool := normalizeToolNameForMatch(server, toolName)
	rawLower := strings.ToLower(strings.TrimSpace(toolName))
	for _, entry := range denyTools {
		e := strings.TrimSpace(entry)
		if e == "" {
			continue
		}
		if strings.ToLower(e) == rawLower || normalizeToolNameForMatch(server, e) == normTool {
			return true
		}
	}
	return false
}

func normalizeToolNameForMatch(server, toolName string) string {
	s := strings.ToLower(strings.TrimSpace(toolName))
	srv := strings.ToLower(strings.TrimSpace(server))
	if srv != "" {
		if strings.HasPrefix(s, srv+"__") && len(s) > len(srv)+2 {
			s = s[len(srv)+2:]
		} else if strings.HasPrefix(s, srv+".") && len(s) > len(srv)+1 {
			s = s[len(srv)+1:]
		}
	}
	return s
}

// SafeJoin joins baseDir and relPath and verifies that the resolved destination
// remains strictly inside baseDir, rejecting NUL bytes, absolute paths, ".." traversal
// segments, and symlink escapes (including dangling symlinks and symlinked parents).
func SafeJoin(baseDir, relPath string) (string, error) {
	if strings.TrimSpace(baseDir) == "" {
		return "", fmt.Errorf("%w: empty base directory", ErrPathTraversal)
	}
	if strings.TrimSpace(relPath) == "" {
		return "", fmt.Errorf("%w: empty relative path", ErrPathTraversal)
	}
	if strings.ContainsRune(baseDir, '\x00') || strings.ContainsRune(relPath, '\x00') {
		return "", fmt.Errorf("%w: NUL byte in path", ErrPathTraversal)
	}
	if filepath.IsAbs(relPath) || strings.HasPrefix(relPath, "/") || strings.HasPrefix(relPath, "\\") {
		return "", fmt.Errorf("%w: absolute path %q is not allowed", ErrPathTraversal, relPath)
	}

	// Reject any ".." segment before cleaning so patterns like "a/../b" or
	// "symlink/../escape" cannot traverse upward.
	normalized := strings.ReplaceAll(relPath, "\\", "/")
	rawParts := strings.Split(normalized, "/")
	segments := make([]string, 0, len(rawParts))
	for _, part := range rawParts {
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			return "", fmt.Errorf("%w: parent traversal in %q", ErrPathTraversal, relPath)
		}
		segments = append(segments, part)
	}
	if len(segments) == 0 {
		return "", fmt.Errorf("%w: path %q resolves to base directory itself", ErrPathTraversal, relPath)
	}

	realBase, err := resolveCanonicalPath(baseDir)
	if err != nil {
		return "", fmt.Errorf("%w: resolve base directory: %v", ErrPathTraversal, err)
	}

	cur := realBase
	for i, seg := range segments {
		next := filepath.Join(cur, seg)
		if !isWithinBase(realBase, next) {
			return "", fmt.Errorf("%w: %q escapes %q", ErrPathTraversal, relPath, realBase)
		}

		info, lstatErr := os.Lstat(next)
		if lstatErr != nil {
			if errors.Is(lstatErr, os.ErrNotExist) {
				// Remaining path components do not exist yet, so no further symlinks
				// can exist along this suffix. Append and verify confinement.
				cur = filepath.Join(append([]string{next}, segments[i+1:]...)...)
				break
			}
			return "", fmt.Errorf("%w: inspect path component: %v", ErrPathTraversal, lstatErr)
		}

		if info.Mode()&os.ModeSymlink != 0 {
			resolved, evalErr := filepath.EvalSymlinks(next)
			if evalErr != nil {
				// Dangling symlink: inspect its target directly and ensure it stays confined.
				target, readErr := os.Readlink(next)
				if readErr != nil {
					return "", fmt.Errorf("%w: unreadable symlink %q", ErrPathTraversal, relPath)
				}
				if !filepath.IsAbs(target) {
					target = filepath.Join(filepath.Dir(next), target)
				}
				targetResolved, canonErr := resolveCanonicalPath(target)
				if canonErr != nil || !isWithinBase(realBase, targetResolved) {
					return "", fmt.Errorf("%w: dangling symlink %q escapes base directory", ErrPathTraversal, relPath)
				}
				cur = targetResolved
				continue
			}
			if !isWithinBase(realBase, resolved) {
				return "", fmt.Errorf("%w: symlink %q resolves outside base directory", ErrPathTraversal, relPath)
			}
			cur = resolved
			continue
		}

		cur = next
	}

	if !isWithinBase(realBase, cur) {
		return "", fmt.Errorf("%w: resolved path escapes base directory", ErrPathTraversal)
	}
	return cur, nil
}

// resolveCanonicalPath returns an absolute path with symlinks resolved for the
// deepest existing ancestor of p, reattaching any non-existent suffix cleanly.
func resolveCanonicalPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)

	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved), nil
	}

	var missing []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		missing = append(missing, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := make([]string, 0, len(missing)+1)
			parts = append(parts, resolved)
			for i := len(missing) - 1; i >= 0; i-- {
				parts = append(parts, missing[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
	}
}

// isWithinBase reports whether target is equal to or strictly inside base.
func isWithinBase(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return false
	}
	return true
}
