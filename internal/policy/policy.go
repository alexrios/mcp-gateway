package policy

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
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
	cfg           manifest.PolicyConfig
	defaultAction string
}

// NewEngine constructs a policy Engine from a manifest PolicyConfig,
// pre-normalizing default policy action once at construction.
func NewEngine(cfg manifest.PolicyConfig) *Engine {
	cp := cfg
	if len(cfg.RedactPatterns) > 0 {
		cp.RedactPatterns = append([]string(nil), cfg.RedactPatterns...)
	}
	def := normalizePolicyAction(cfg.DefaultAction)
	if def == "" {
		def = "allow"
	}
	return &Engine{
		cfg:           cp,
		defaultAction: def,
	}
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
	if len(srvCfg.DenyTools) > 0 && isDeniedTool(server, toolName, srvCfg.DenyTools) {
		return &ViolationError{
			Server: server,
			Tool:   toolName,
			Policy: "deny",
			Reason: "tool is listed in server deny_tools",
			Err:    ErrToolDenied,
		}
	}

	var pol string
	switch srvCfg.Policy {
	case "":
		if e != nil {
			pol = e.defaultAction
		} else {
			pol = "allow"
		}
	case "allow", "deny", "dry_run_only":
		pol = srvCfg.Policy
	default:
		pol = normalizePolicyAction(srvCfg.Policy)
		if pol == "" {
			if e != nil {
				pol = e.defaultAction
			} else {
				pol = "allow"
			}
		}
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

func normalizePolicyAction(raw string) string {
	s := strings.TrimSpace(raw)
	switch s {
	case "", "allow", "deny", "dry_run_only":
		return s
	default:
		return strings.ToLower(s)
	}
}

func isDeniedTool(server, toolName string, denyTools []string) bool {
	if len(denyTools) == 0 {
		return false
	}
	rawTool := trimSpaceFast(toolName)
	srv := trimSpaceFast(server)
	normTool := stripServerPrefixFold(srv, rawTool)
	sameTool := len(normTool) == len(rawTool)

	for _, entry := range denyTools {
		e := trimSpaceFast(entry)
		if e == "" {
			continue
		}
		if equalFoldFast(e, rawTool) {
			return true
		}
		normEntry := stripServerPrefixFold(srv, e)
		if (!sameTool || len(normEntry) != len(e)) && equalFoldFast(normEntry, normTool) {
			return true
		}
	}
	return false
}

func trimSpaceFast(s string) string {
	if len(s) > 0 && s[0] > ' ' && s[len(s)-1] > ' ' && s[0] < 0x80 && s[len(s)-1] < 0x80 {
		return s
	}
	return strings.TrimSpace(s)
}

// stripServerPrefixFold strips a leading case-insensitive "<srv>__" or "<srv>."
// prefix from s without allocating in the ASCII path.
func stripServerPrefixFold(srv, s string) string {
	n := len(srv)
	if n == 0 {
		return s
	}
	if len(s) <= n+1 {
		for i := 0; i < n; i++ {
			if srv[i] >= 0x80 {
				return stripServerPrefixUnicode(srv, s)
			}
		}
		return s
	}
	for i := 0; i < n; i++ {
		cs, cp := s[i], srv[i]
		if cs == cp {
			continue
		}
		if cs >= 0x80 || cp >= 0x80 {
			return stripServerPrefixUnicode(srv, s)
		}
		if toLowerASCII(cs) != toLowerASCII(cp) {
			return s
		}
	}
	if len(s) > n+2 && s[n] == '_' && s[n+1] == '_' {
		return s[n+2:]
	}
	if s[n] == '.' {
		return s[n+1:]
	}
	return s
}

func stripServerPrefixUnicode(srv, s string) string {
	ls := strings.ToLower(s)
	lsrv := strings.ToLower(srv)
	if lsrv != "" {
		if strings.HasPrefix(ls, lsrv+"__") && len(ls) > len(lsrv)+2 {
			return ls[len(lsrv)+2:]
		}
		if strings.HasPrefix(ls, lsrv+".") && len(ls) > len(lsrv)+1 {
			return ls[len(lsrv)+1:]
		}
	}
	return ls
}

func equalFoldFast(a, b string) bool {
	if a == b {
		return true
	}
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	a0, b0 := a[0], b[0]
	if a0 != b0 {
		if a0 >= 0x80 || b0 >= 0x80 {
			return strings.ToLower(a) == strings.ToLower(b)
		}
		if toLowerASCII(a0) != toLowerASCII(b0) {
			return false
		}
	}
	if len(a) != len(b) {
		for i := 0; i < len(a); i++ {
			if a[i] >= 0x80 {
				return strings.ToLower(a) == strings.ToLower(b)
			}
		}
		for i := 0; i < len(b); i++ {
			if b[i] >= 0x80 {
				return strings.ToLower(a) == strings.ToLower(b)
			}
		}
		return false
	}
	for i := 1; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca >= 0x80 || cb >= 0x80 {
			return strings.ToLower(a) == strings.ToLower(b)
		}
		if toLowerASCII(ca) != toLowerASCII(cb) {
			return false
		}
	}
	return true
}

func toLowerASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

// SafeJoin joins baseDir and relPath and verifies that the resolved destination
// remains strictly inside baseDir, rejecting NUL bytes, absolute paths, ".." traversal
// segments, and symlink escapes (including dangling symlinks and symlinked parents).
func SafeJoin(baseDir, relPath string) (string, error) {
	if strings.TrimSpace(baseDir) == "" {
		return "", fmt.Errorf("%w: empty base directory", ErrPathTraversal)
	}
	if strings.IndexByte(baseDir, 0) >= 0 {
		return "", fmt.Errorf("%w: NUL byte in path", ErrPathTraversal)
	}
	var segBuf [16]string
	segments, err := parseSafeRelSegments(relPath, segBuf[:0])
	if err != nil {
		return "", err
	}

	realBase, err := resolveCanonicalPath(baseDir)
	if err != nil {
		return "", fmt.Errorf("%w: resolve base directory: %v", ErrPathTraversal, err)
	}

	resolved, _, err := safeJoinSegments(realBase, relPath, segments)
	return resolved, err
}

// SafeJoinCanonical joins canonicalBase and relPath with identical confinement and
// live/dangling symlink rejection semantics as SafeJoin, assuming canonicalBase is
// already cleaned and EvalSymlinks-resolved (skipping the ancestor walk from "/").
func SafeJoinCanonical(canonicalBase, relPath string) (string, error) {
	resolved, _, err := SafeJoinCanonicalStat(canonicalBase, relPath)
	return resolved, err
}

// SafeJoinCanonicalStat behaves identically to SafeJoinCanonical and additionally
// returns the os.FileInfo observed for the final path component when it already
// exists as a non-symlink entry (or nil if the leaf does not exist or was reached
// via a resolved internal symlink). Callers can reuse this FileInfo to avoid a
// redundant os.Stat syscall on hot paths.
func SafeJoinCanonicalStat(canonicalBase, relPath string) (string, os.FileInfo, error) {
	if strings.TrimSpace(canonicalBase) == "" {
		return "", nil, fmt.Errorf("%w: empty base directory", ErrPathTraversal)
	}
	if strings.IndexByte(canonicalBase, 0) >= 0 {
		return "", nil, fmt.Errorf("%w: NUL byte in path", ErrPathTraversal)
	}
	var segBuf [16]string
	segments, err := parseSafeRelSegments(relPath, segBuf[:0])
	if err != nil {
		return "", nil, err
	}

	realBase := filepath.Clean(canonicalBase)
	if !filepath.IsAbs(realBase) {
		var resolveErr error
		realBase, resolveErr = resolveCanonicalPath(realBase)
		if resolveErr != nil {
			return "", nil, fmt.Errorf("%w: resolve base directory: %v", ErrPathTraversal, resolveErr)
		}
	}

	return safeJoinSegments(realBase, relPath, segments)
}

func parseSafeRelSegments(relPath string, dst []string) ([]string, error) {
	if strings.TrimSpace(relPath) == "" {
		return nil, fmt.Errorf("%w: empty relative path", ErrPathTraversal)
	}
	if strings.IndexByte(relPath, 0) >= 0 {
		return nil, fmt.Errorf("%w: NUL byte in path", ErrPathTraversal)
	}
	if filepath.IsAbs(relPath) || relPath[0] == '/' || relPath[0] == '\\' {
		return nil, fmt.Errorf("%w: absolute path %q is not allowed", ErrPathTraversal, relPath)
	}

	// Single-segment fast path (zero allocations for e.g. content-addressed blob filenames).
	if strings.IndexByte(relPath, '/') < 0 && strings.IndexByte(relPath, '\\') < 0 {
		if relPath == "." {
			return nil, fmt.Errorf("%w: path %q resolves to base directory itself", ErrPathTraversal, relPath)
		}
		if relPath == ".." {
			return nil, fmt.Errorf("%w: parent traversal in %q", ErrPathTraversal, relPath)
		}
		return append(dst, relPath), nil
	}

	// Reject any ".." segment before cleaning so patterns like "a/../b" or
	// "symlink/../escape" cannot traverse upward.
	start := 0
	for i := 0; i <= len(relPath); i++ {
		if i == len(relPath) || relPath[i] == '/' || relPath[i] == '\\' {
			part := relPath[start:i]
			start = i + 1
			if part == "" || part == "." {
				continue
			}
			if part == ".." {
				return nil, fmt.Errorf("%w: parent traversal in %q", ErrPathTraversal, relPath)
			}
			dst = append(dst, part)
		}
	}
	if len(dst) == 0 {
		return nil, fmt.Errorf("%w: path %q resolves to base directory itself", ErrPathTraversal, relPath)
	}
	return dst, nil
}

func joinCleanChild(parent, child string) string {
	if len(parent) > 0 && parent[len(parent)-1] == filepath.Separator {
		return parent + child
	}
	return parent + string(filepath.Separator) + child
}

func safeJoinSegments(realBase, relPath string, segments []string) (string, os.FileInfo, error) {
	cur := realBase
	var leafInfo os.FileInfo
	lastIdx := len(segments) - 1
	for i, seg := range segments {
		next := joinCleanChild(cur, seg)
		if !isWithinBase(realBase, next) {
			return "", nil, fmt.Errorf("%w: %q escapes %q", ErrPathTraversal, relPath, realBase)
		}

		info, lstatErr := os.Lstat(next)
		if lstatErr != nil {
			if errors.Is(lstatErr, os.ErrNotExist) {
				// Remaining path components do not exist yet, so no further symlinks
				// can exist along this suffix. Append and verify confinement.
				cur = next
				for _, rem := range segments[i+1:] {
					cur = joinCleanChild(cur, rem)
				}
				leafInfo = nil
				break
			}
			return "", nil, fmt.Errorf("%w: inspect path component: %v", ErrPathTraversal, lstatErr)
		}

		if info.Mode()&os.ModeSymlink != 0 {
			resolved, evalErr := filepath.EvalSymlinks(next)
			if evalErr != nil {
				// Dangling symlink: inspect its target directly and ensure it stays confined.
				target, readErr := os.Readlink(next)
				if readErr != nil {
					return "", nil, fmt.Errorf("%w: unreadable symlink %q", ErrPathTraversal, relPath)
				}
				if !filepath.IsAbs(target) {
					target = filepath.Join(filepath.Dir(next), target)
				}
				targetResolved, canonErr := resolveCanonicalPath(target)
				if canonErr != nil || !isWithinBase(realBase, targetResolved) {
					return "", nil, fmt.Errorf("%w: dangling symlink %q escapes base directory", ErrPathTraversal, relPath)
				}
				cur = targetResolved
				leafInfo = nil
				continue
			}
			resolved = filepath.Clean(resolved)
			if !isWithinBase(realBase, resolved) {
				return "", nil, fmt.Errorf("%w: symlink %q resolves outside base directory", ErrPathTraversal, relPath)
			}
			cur = resolved
			leafInfo = nil
			continue
		}

		cur = next
		if i == lastIdx {
			leafInfo = info
		}
	}

	if !isWithinBase(realBase, cur) {
		return "", nil, fmt.Errorf("%w: resolved path escapes base directory", ErrPathTraversal)
	}
	return cur, leafInfo, nil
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
	if filepath.IsAbs(base) && filepath.IsAbs(target) {
		if target == base {
			return true
		}
		if len(base) == 1 && base[0] == filepath.Separator {
			return true
		}
		return len(target) > len(base) && target[len(base)] == filepath.Separator && strings.HasPrefix(target, base)
	}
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
