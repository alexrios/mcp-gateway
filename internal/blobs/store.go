package blobs

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alexrios/mcp-gateway/internal/manifest"
	"github.com/alexrios/mcp-gateway/internal/policy"
)

var (
	// ErrNotFound is returned when a requested blob file does not exist.
	ErrNotFound = errors.New("blobs: not found")
	// ErrTooLarge is returned when blob content exceeds the configured maxBytes limit.
	ErrTooLarge = errors.New("blobs: content exceeds maximum allowed size")
	// ErrDigestMismatch is returned when blob bytes do not match the filename's SHA-256 digest.
	ErrDigestMismatch = errors.New("blobs: sha256 digest mismatch")
	// ErrInvalidPath is returned when a blob filename does not carry a valid SHA-256 digest prefix.
	ErrInvalidPath = errors.New("blobs: invalid blob filename digest")
)

// Ref describes a content-addressed binary/oversized blob stored on disk.
type Ref struct {
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	MimeType  string `json:"mime_type"`
	SizeBytes int64  `json:"size_bytes"`
}

// Store is a zero-SQLite, content-addressed SHA-256 blob store strictly confined
// under dir via policy.SafeJoin with atomic writes, oldest-first directory pruning,
// and tamper verification on Read.
type Store struct {
	dir           string
	maxBytes      int64
	maxTotalBytes int64

	mu       sync.RWMutex
	pruneMu  sync.Mutex
	verified map[string]Ref // relPath -> last verified Ref
	hits     atomic.Int64
}

// NewStore initializes a blob Store confined to dir using the default total
// directory size cap (manifest.DefaultMaxBlobDirBytes).
// If dir is empty, manifest.DefaultBlobsDir is used.
// If maxBytes <= 0, manifest.DefaultMaxBlobBytes is used.
func NewStore(dir string, maxBytes int64) (*Store, error) {
	return NewStoreWithLimit(dir, maxBytes, manifest.DefaultMaxBlobDirBytes)
}

// NewStoreWithLimit initializes a blob Store confined to dir with explicit per-blob
// (maxBlobBytes) and total-directory (maxTotalBytes) byte limits.
// If dir is empty, manifest.DefaultBlobsDir is used.
// Non-positive limits fall back to manifest.DefaultMaxBlobBytes and manifest.DefaultMaxBlobDirBytes.
func NewStoreWithLimit(dir string, maxBlobBytes, maxTotalBytes int64) (*Store, error) {
	if strings.TrimSpace(dir) == "" {
		dir = manifest.DefaultBlobsDir
	}
	expanded, err := expandHome(dir)
	if err != nil {
		return nil, fmt.Errorf("blobs: expand dir: %w", err)
	}
	absDir, err := filepath.Abs(expanded)
	if err != nil {
		return nil, fmt.Errorf("blobs: resolve dir: %w", err)
	}
	if err := os.MkdirAll(absDir, 0o700); err != nil {
		return nil, fmt.Errorf("blobs: create dir %q: %w", absDir, err)
	}
	realDir, err := filepath.EvalSymlinks(absDir)
	if err != nil {
		return nil, fmt.Errorf("blobs: eval symlinks %q: %w", absDir, err)
	}
	if maxBlobBytes <= 0 {
		maxBlobBytes = manifest.DefaultMaxBlobBytes
	}
	if maxTotalBytes <= 0 {
		maxTotalBytes = manifest.DefaultMaxBlobDirBytes
	}
	return &Store{
		dir:           realDir,
		maxBytes:      maxBlobBytes,
		maxTotalBytes: maxTotalBytes,
		verified:      make(map[string]Ref),
	}, nil
}

// Dir returns the canonical resolved directory backing this Store.
func (s *Store) Dir() string {
	return s.dir
}

// Put stores data under <sha256>.<ext> inside the store directory, enforcing maxBytes
// and deduplicating identical content without unnecessary disk rewrites.
func (s *Store) Put(mimeType string, data []byte) (Ref, error) {
	if s.maxBytes > 0 && int64(len(data)) > s.maxBytes {
		return Ref{}, fmt.Errorf("%w: blob is %d bytes (max %d)", ErrTooLarge, len(data), s.maxBytes)
	}

	digest := sha256Hex(data)
	ext := extensionForMIME(mimeType)
	relPath := digest + ext

	fullPath, err := policy.SafeJoin(s.dir, relPath)
	if err != nil {
		return Ref{}, err
	}

	normMime := normalizeMIMEType(mimeType, ext)
	ref := Ref{
		Path:      relPath,
		SHA256:    digest,
		MimeType:  normMime,
		SizeBytes: int64(len(data)),
	}

	// Content-addressed deduplication: skip rewrite if already cached and intact on disk.
	needWrite := true
	s.mu.RLock()
	cached, ok := s.verified[relPath]
	s.mu.RUnlock()
	if ok && cached.SHA256 == digest {
		if st, err := os.Stat(fullPath); err == nil && st.Size() == int64(len(data)) {
			needWrite = false
		}
	}

	if needWrite {
		if err := atomicWriteFile(fullPath, data, 0o600); err != nil {
			return Ref{}, fmt.Errorf("blobs: write %q: %w", relPath, err)
		}
	}

	s.mu.Lock()
	s.verified[relPath] = ref
	s.mu.Unlock()

	if s.maxTotalBytes > 0 {
		s.pruneIfNeeded(relPath)
	}

	return ref, nil
}

type blobDiskEntry struct {
	name    string
	size    int64
	modTime time.Time
}

func (s *Store) pruneIfNeeded(keepRelPath string) {
	s.pruneMu.Lock()
	defer s.pruneMu.Unlock()

	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}

	var (
		totalSize  int64
		candidates []blobDiskEntry
	)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || strings.HasPrefix(name, ".mcpgw-blob-") {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		sz := info.Size()
		totalSize += sz
		if name != keepRelPath {
			candidates = append(candidates, blobDiskEntry{
				name:    name,
				size:    sz,
				modTime: info.ModTime(),
			})
		}
	}

	if totalSize <= s.maxTotalBytes || len(candidates) == 0 {
		return
	}

	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].modTime.Equal(candidates[j].modTime) {
			return candidates[i].modTime.Before(candidates[j].modTime)
		}
		return candidates[i].name < candidates[j].name
	})

	for _, c := range candidates {
		if totalSize <= s.maxTotalBytes {
			break
		}
		if err := os.Remove(filepath.Join(s.dir, c.name)); err == nil || errors.Is(err, os.ErrNotExist) {
			totalSize -= c.size
			s.mu.Lock()
			delete(s.verified, c.name)
			s.mu.Unlock()
		}
	}
}

// Read validates relPath via policy.SafeJoin, reads the blob from disk, verifies its
// SHA-256 digest matches the filename digest (returning ErrDigestMismatch on tamper),
// and tracks verified digest cache hits.
func (s *Store) Read(relPath string) ([]byte, Ref, error) {
	fullPath, err := policy.SafeJoin(s.dir, relPath)
	if err != nil {
		return nil, Ref{}, err
	}

	expectedDigest, ext, ok := parseDigestFilename(relPath)
	if !ok {
		return nil, Ref{}, fmt.Errorf("%w: %q", ErrInvalidPath, relPath)
	}

	raw, err := os.ReadFile(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, Ref{}, fmt.Errorf("%w: %s", ErrNotFound, relPath)
		}
		return nil, Ref{}, fmt.Errorf("blobs: read %q: %w", relPath, err)
	}

	if s.maxBytes > 0 && int64(len(raw)) > s.maxBytes {
		return nil, Ref{}, fmt.Errorf("%w: %s is %d bytes (max %d)", ErrTooLarge, relPath, len(raw), s.maxBytes)
	}

	computed := sha256Hex(raw)
	if computed != expectedDigest {
		s.mu.Lock()
		delete(s.verified, relPath)
		s.mu.Unlock()
		return nil, Ref{}, fmt.Errorf("%w: %s expected %s, got %s", ErrDigestMismatch, relPath, expectedDigest, computed)
	}

	s.mu.Lock()
	cached, wasCached := s.verified[relPath]
	mimeType := mimeFromExt(ext)
	if wasCached && cached.SHA256 == computed {
		if cached.MimeType != "" {
			mimeType = cached.MimeType
		}
		s.hits.Add(1)
	}
	ref := Ref{
		Path:      relPath,
		SHA256:    computed,
		MimeType:  mimeType,
		SizeBytes: int64(len(raw)),
	}
	s.verified[relPath] = ref
	s.mu.Unlock()

	return raw, ref, nil
}

// Hits returns the cumulative count of verified digest cache hits on Read.
func (s *Store) Hits() int64 {
	return s.hits.Load()
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func parseDigestFilename(relPath string) (digest, ext string, ok bool) {
	base := filepath.Base(relPath)
	ext = filepath.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	if len(stem) != 64 {
		return "", "", false
	}
	for i := 0; i < len(stem); i++ {
		c := stem[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", "", false
		}
	}
	return stem, ext, true
}

func atomicWriteFile(dst string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(dst)
	tmp, err := os.CreateTemp(dir, ".mcpgw-blob-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		return err
	}
	success = true
	return nil
}

func expandHome(p string) (string, error) {
	if p == "~" || strings.HasPrefix(p, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		if p == "~" {
			return home, nil
		}
		return filepath.Join(home, p[2:]), nil
	}
	return p, nil
}

func normalizeMIMEType(mimeType, ext string) string {
	mediaType, _, err := mime.ParseMediaType(mimeType)
	if err == nil && mediaType != "" {
		return mediaType
	}
	trimmed := strings.TrimSpace(strings.ToLower(mimeType))
	if trimmed != "" {
		return trimmed
	}
	return mimeFromExt(ext)
}

func mimeFromExt(ext string) string {
	switch strings.ToLower(ext) {
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".webp":
		return "image/webp"
	case ".gif":
		return "image/gif"
	case ".svg":
		return "image/svg+xml"
	case ".wav":
		return "audio/wav"
	case ".mp3":
		return "audio/mpeg"
	case ".ogg":
		return "audio/ogg"
	case ".pdf":
		return "application/pdf"
	case ".json":
		return "application/json"
	case ".txt":
		return "text/plain"
	case ".md":
		return "text/markdown"
	default:
		if typ := mime.TypeByExtension(ext); typ != "" {
			if mt, _, err := mime.ParseMediaType(typ); err == nil && mt != "" {
				return mt
			}
			return typ
		}
		return "application/octet-stream"
	}
}

func extensionForMIME(mimeType string) string {
	mediaType, _, err := mime.ParseMediaType(mimeType)
	if err != nil {
		mediaType = strings.TrimSpace(strings.ToLower(mimeType))
	}
	switch mediaType {
	case "image/png":
		return ".png"
	case "image/jpeg", "image/jpg":
		return ".jpg"
	case "image/webp":
		return ".webp"
	case "image/gif":
		return ".gif"
	case "image/svg+xml":
		return ".svg"
	case "audio/wav", "audio/x-wav":
		return ".wav"
	case "audio/mpeg":
		return ".mp3"
	case "audio/ogg":
		return ".ogg"
	case "application/pdf":
		return ".pdf"
	case "application/json":
		return ".json"
	case "text/plain":
		return ".txt"
	case "text/markdown":
		return ".md"
	case "":
		return ".bin"
	}
	if exts, err := mime.ExtensionsByType(mediaType); err == nil && len(exts) > 0 {
		return exts[0]
	}
	return ".bin"
}
