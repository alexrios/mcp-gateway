package blobs

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/policy"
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

const maxRecycledIndexNodes = 64

// Ref describes a content-addressed binary/oversized blob stored on disk.
type Ref struct {
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	MimeType  string `json:"mime_type"`
	SizeBytes int64  `json:"size_bytes"`
}

type blobIndexNode struct {
	name    string
	size    int64
	modTime time.Time
	heapIdx int
}

// Store is a zero-SQLite, content-addressed SHA-256 blob store strictly confined
// under dir via policy.SafeJoinCanonical with atomic writes, oldest-first directory
// pruning, and tamper verification on Read.
type Store struct {
	dir           string
	maxBytes      int64
	maxTotalBytes int64

	mu       sync.RWMutex
	verified map[string]Ref // relPath -> last verified Ref
	hits     atomic.Int64

	// Lazy in-memory oldest-first blob index guarded by pruneMu.
	// Lock hierarchy: pruneMu -> mu (never reversed).
	pruneMu       sync.Mutex
	indexInit     bool
	idxTotalBytes int64
	idxByName     map[string]*blobIndexNode
	idxHeap       []*blobIndexNode
	freeNodes     []*blobIndexNode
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
	realDir = filepath.Clean(realDir)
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
// and deduplicating identical content without unnecessary disk rewrites or directory scans.
func (s *Store) Put(mimeType string, data []byte) (Ref, error) {
	if s.maxBytes > 0 && int64(len(data)) > s.maxBytes {
		return Ref{}, fmt.Errorf("%w: blob is %d bytes (max %d)", ErrTooLarge, len(data), s.maxBytes)
	}

	sum := sha256.Sum256(data)
	normMime, ext := parseMIMEAndExt(mimeType)

	var stackBuf [96]byte
	var relBytes []byte
	if 64+len(ext) <= len(stackBuf) {
		hex.Encode(stackBuf[:64], sum[:])
		copy(stackBuf[64:], ext)
		relBytes = stackBuf[:64+len(ext)]
	} else {
		relBytes = make([]byte, 64+len(ext))
		hex.Encode(relBytes[:64], sum[:])
		copy(relBytes[64:], ext)
	}

	// Content-addressed deduplication fast path: avoid string allocation, duplicate
	// os.Stat syscall, disk write, exclusive lock, and pruning when already verified.
	s.mu.RLock()
	cached, ok := s.verified[string(relBytes)]
	s.mu.RUnlock()

	if ok && cached.SizeBytes == int64(len(data)) && cached.SHA256 == string(relBytes[:64]) {
		fullPath, st, err := policy.SafeJoinCanonicalStat(s.dir, cached.Path)
		if err != nil {
			return Ref{}, err
		}
		if st == nil {
			// Leaf was missing or reached via a confined internal symlink; inspect target.
			if statInfo, statErr := os.Stat(fullPath); statErr == nil {
				st = statInfo
			}
		}
		if st != nil && st.Mode().IsRegular() && st.Size() == int64(len(data)) {
			if cached.MimeType == normMime {
				return cached, nil
			}
			ref := cached
			ref.MimeType = normMime
			s.mu.Lock()
			s.verified[cached.Path] = ref
			s.mu.Unlock()
			return ref, nil
		}
	}

	relPath := string(relBytes)
	digest := relPath[:64]

	fullPath, err := policy.SafeJoinCanonical(s.dir, relPath)
	if err != nil {
		return Ref{}, err
	}

	if err := atomicWriteFile(fullPath, data, 0o600); err != nil {
		return Ref{}, fmt.Errorf("blobs: write %q: %w", relPath, err)
	}

	ref := Ref{
		Path:      relPath,
		SHA256:    digest,
		MimeType:  normMime,
		SizeBytes: int64(len(data)),
	}

	s.mu.Lock()
	s.verified[relPath] = ref
	s.mu.Unlock()

	if s.maxTotalBytes > 0 {
		s.recordWriteAndPrune(relPath, int64(len(data)))
	}

	return ref, nil
}

func (s *Store) recordWriteAndPrune(keepRelPath string, writtenSize int64) {
	s.pruneMu.Lock()
	defer s.pruneMu.Unlock()

	if !s.indexInit {
		if !s.rebuildIndexLocked() {
			return
		}
	} else {
		now := time.Now()
		if existing, ok := s.idxByName[keepRelPath]; ok {
			s.idxTotalBytes += writtenSize - existing.size
			existing.size = writtenSize
			existing.modTime = now
			s.heapFix(existing.heapIdx)
		} else {
			node := s.allocIndexNode(keepRelPath, writtenSize, now)
			s.idxByName[keepRelPath] = node
			s.heapPush(node)
			s.idxTotalBytes += writtenSize
		}
	}

	if s.idxTotalBytes <= s.maxTotalBytes {
		return
	}

	s.evictOverCapLocked(keepRelPath, true)
}

func (s *Store) rebuildIndexLocked() bool {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return false
	}

	// Recycle old nodes if rebuilding after external mutation.
	for _, node := range s.idxHeap {
		s.recycleIndexNode(node)
	}
	s.idxHeap = s.idxHeap[:0]
	if s.idxByName == nil {
		s.idxByName = make(map[string]*blobIndexNode, len(entries))
	} else {
		clear(s.idxByName)
	}

	var totalSize int64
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
		node := s.allocIndexNode(name, sz, info.ModTime())
		node.heapIdx = len(s.idxHeap)
		s.idxHeap = append(s.idxHeap, node)
		s.idxByName[name] = node
	}

	// O(N) Floyd heapify.
	for i := len(s.idxHeap)/2 - 1; i >= 0; i-- {
		s.heapSiftDown(i, len(s.idxHeap))
	}

	s.idxTotalBytes = totalSize
	s.indexInit = true
	return true
}

func (s *Store) evictOverCapLocked(keepRelPath string, allowResync bool) {
	var (
		evictedBuf [8]string
		evicted    = evictedBuf[:0]
		skipped    *blobIndexNode
	)
	resynced := false

	for s.idxTotalBytes > s.maxTotalBytes && len(s.idxHeap) > 0 {
		top := s.heapPop()
		if top.name == keepRelPath {
			skipped = top
			continue
		}
		err := os.Remove(joinDirChild(s.dir, top.name))
		if err == nil {
			delete(s.idxByName, top.name)
			s.idxTotalBytes -= top.size
			evicted = append(evicted, top.name)
			s.recycleIndexNode(top)
			continue
		}
		if errors.Is(err, os.ErrNotExist) {
			// External deletion detected: drop stale entry and rebuild index once
			// from disk so accounting reflects actual occupancy before further eviction.
			delete(s.idxByName, top.name)
			s.idxTotalBytes -= top.size
			evicted = append(evicted, top.name)
			s.recycleIndexNode(top)
			if allowResync && !resynced {
				resynced = true
				skipped = nil
				if !s.rebuildIndexLocked() {
					break
				}
			}
			continue
		}
		// Unexpected OS error removing file: keep entry in index and stop pruning.
		s.heapPush(top)
		break
	}

	if skipped != nil {
		s.heapPush(skipped)
	}

	if len(evicted) > 0 {
		s.mu.Lock()
		for _, name := range evicted {
			delete(s.verified, name)
		}
		s.mu.Unlock()
	}
}

func (s *Store) allocIndexNode(name string, size int64, modTime time.Time) *blobIndexNode {
	var node *blobIndexNode
	if n := len(s.freeNodes); n > 0 {
		node = s.freeNodes[n-1]
		s.freeNodes[n-1] = nil
		s.freeNodes = s.freeNodes[:n-1]
	} else {
		node = new(blobIndexNode)
	}
	node.name = name
	node.size = size
	node.modTime = modTime
	node.heapIdx = -1
	return node
}

func (s *Store) recycleIndexNode(node *blobIndexNode) {
	node.name = ""
	node.size = 0
	node.modTime = time.Time{}
	node.heapIdx = -1
	if len(s.freeNodes) < maxRecycledIndexNodes {
		s.freeNodes = append(s.freeNodes, node)
	}
}

func blobNodeLess(a, b *blobIndexNode) bool {
	if !a.modTime.Equal(b.modTime) {
		return a.modTime.Before(b.modTime)
	}
	return a.name < b.name
}

func (s *Store) heapPush(node *blobIndexNode) {
	node.heapIdx = len(s.idxHeap)
	s.idxHeap = append(s.idxHeap, node)
	s.heapSiftUp(node.heapIdx)
}

func (s *Store) heapPop() *blobIndexNode {
	n := len(s.idxHeap) - 1
	top := s.idxHeap[0]
	last := s.idxHeap[n]
	s.idxHeap[n] = nil
	s.idxHeap = s.idxHeap[:n]
	top.heapIdx = -1
	if n > 0 {
		s.idxHeap[0] = last
		last.heapIdx = 0
		s.heapSiftDown(0, n)
	}
	return top
}

func (s *Store) heapFix(i int) {
	if !s.heapSiftDown(i, len(s.idxHeap)) {
		s.heapSiftUp(i)
	}
}

func (s *Store) heapSiftUp(j int) {
	for {
		i := (j - 1) / 2
		if i == j || !blobNodeLess(s.idxHeap[j], s.idxHeap[i]) {
			break
		}
		s.idxHeap[i], s.idxHeap[j] = s.idxHeap[j], s.idxHeap[i]
		s.idxHeap[i].heapIdx = i
		s.idxHeap[j].heapIdx = j
		j = i
	}
}

func (s *Store) heapSiftDown(i0, n int) bool {
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && blobNodeLess(s.idxHeap[j2], s.idxHeap[j1]) {
			j = j2
		}
		if !blobNodeLess(s.idxHeap[j], s.idxHeap[i]) {
			break
		}
		s.idxHeap[i], s.idxHeap[j] = s.idxHeap[j], s.idxHeap[i]
		s.idxHeap[i].heapIdx = i
		s.idxHeap[j].heapIdx = j
		i = j
	}
	return i > i0
}

func joinDirChild(dir, child string) string {
	if len(dir) > 0 && dir[len(dir)-1] == filepath.Separator {
		return dir + child
	}
	return dir + string(filepath.Separator) + child
}

// Read validates relPath via policy.SafeJoinCanonical, checks size bounds before
// allocating/reading, verifies its SHA-256 digest matches the filename digest
// (returning ErrDigestMismatch on tamper), and tracks verified digest cache hits.
func (s *Store) Read(relPath string) ([]byte, Ref, error) {
	var (
		fullPath       string
		leafInfo       os.FileInfo
		expectedDigest string
		ext            string
		ok             bool
		err            error
	)

	// Validate parseDigestFilename before filesystem calls on normal single-segment
	// paths, while preserving policy.ErrPathTraversal precedence for traversal,
	// absolute, NUL, or multi-segment symlink paths.
	if isSingleSegmentRelPath(relPath) {
		expectedDigest, ext, ok = parseDigestFilename(relPath)
		if !ok {
			return nil, Ref{}, fmt.Errorf("%w: %q", ErrInvalidPath, relPath)
		}
		fullPath, leafInfo, err = policy.SafeJoinCanonicalStat(s.dir, relPath)
		if err != nil {
			return nil, Ref{}, err
		}
	} else {
		fullPath, leafInfo, err = policy.SafeJoinCanonicalStat(s.dir, relPath)
		if err != nil {
			return nil, Ref{}, err
		}
		expectedDigest, ext, ok = parseDigestFilename(relPath)
		if !ok {
			return nil, Ref{}, fmt.Errorf("%w: %q", ErrInvalidPath, relPath)
		}
	}

	// Early size check before even opening the file descriptor.
	if leafInfo != nil && s.maxBytes > 0 && leafInfo.Size() > s.maxBytes {
		return nil, Ref{}, fmt.Errorf("%w: %s is %d bytes (max %d)", ErrTooLarge, relPath, leafInfo.Size(), s.maxBytes)
	}

	f, err := os.Open(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, Ref{}, fmt.Errorf("%w: %s", ErrNotFound, relPath)
		}
		return nil, Ref{}, fmt.Errorf("blobs: read %q: %w", relPath, err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return nil, Ref{}, fmt.Errorf("blobs: stat %q: %w", relPath, err)
	}
	fileSize := fi.Size()
	if s.maxBytes > 0 && fileSize > s.maxBytes {
		return nil, Ref{}, fmt.Errorf("%w: %s is %d bytes (max %d)", ErrTooLarge, relPath, fileSize, s.maxBytes)
	}

	raw, err := readFileBounded(f, fileSize, s.maxBytes)
	if err != nil {
		return nil, Ref{}, fmt.Errorf("blobs: read %q: %w", relPath, err)
	}
	if s.maxBytes > 0 && int64(len(raw)) > s.maxBytes {
		return nil, Ref{}, fmt.Errorf("%w: %s is %d bytes (max %d)", ErrTooLarge, relPath, len(raw), s.maxBytes)
	}

	sum := sha256.Sum256(raw)
	var hexBuf [64]byte
	hex.Encode(hexBuf[:], sum[:])
	if string(hexBuf[:]) != expectedDigest {
		computed := string(hexBuf[:])
		s.mu.Lock()
		delete(s.verified, relPath)
		s.mu.Unlock()
		return nil, Ref{}, fmt.Errorf("%w: %s expected %s, got %s", ErrDigestMismatch, relPath, expectedDigest, computed)
	}

	// Fast path on verified cache hit: shared RLock and skip mimeFromExt.
	s.mu.RLock()
	cached, wasCached := s.verified[relPath]
	s.mu.RUnlock()
	if wasCached && cached.SHA256 == expectedDigest && cached.SizeBytes == int64(len(raw)) && cached.MimeType != "" {
		s.hits.Add(1)
		return raw, cached, nil
	}

	mimeType := mimeFromExt(ext)
	s.mu.Lock()
	cached, wasCached = s.verified[relPath]
	if wasCached && cached.SHA256 == expectedDigest {
		if cached.MimeType != "" {
			mimeType = cached.MimeType
		}
		s.hits.Add(1)
	}
	ref := Ref{
		Path:      relPath,
		SHA256:    expectedDigest,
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

func readFileBounded(f *os.File, sizeHint, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return io.ReadAll(f)
	}
	limit := maxBytes + 1
	if maxBytes == math.MaxInt64 {
		limit = math.MaxInt64
	}
	initCap := int64(512)
	if sizeHint >= 0 && sizeHint+1 > initCap {
		initCap = sizeHint + 1
	}
	if initCap > limit {
		initCap = limit
	}
	buf := make([]byte, 0, int(initCap))
	lr := io.LimitReader(f, limit)
	for {
		if len(buf) == cap(buf) {
			if int64(cap(buf)) >= limit {
				break
			}
			nextCap := int64(cap(buf)) * 2
			if nextCap > limit {
				nextCap = limit
			}
			grown := make([]byte, len(buf), int(nextCap))
			copy(grown, buf)
			buf = grown
		}
		n, err := lr.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if err == io.EOF {
				return buf, nil
			}
			return nil, err
		}
	}
	return buf, nil
}

func isSingleSegmentRelPath(relPath string) bool {
	if relPath == "" || relPath == "." || relPath == ".." {
		return false
	}
	if strings.TrimSpace(relPath) == "" {
		return false
	}
	if strings.IndexByte(relPath, 0) >= 0 ||
		strings.IndexByte(relPath, '/') >= 0 ||
		strings.IndexByte(relPath, '\\') >= 0 {
		return false
	}
	return !filepath.IsAbs(relPath)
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
	// os.CreateTemp creates files with mode 0600 on POSIX; only Chmod if another mode is requested.
	if perm != 0o600 {
		if err := tmp.Chmod(perm); err != nil {
			_ = tmp.Close()
			return err
		}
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

func parseMIMEAndExt(mimeType string) (normMime, ext string) {
	// Zero-alloc fast path for common canonical MIME types.
	switch mimeType {
	case "application/json":
		return "application/json", ".json"
	case "text/plain":
		return "text/plain", ".txt"
	case "image/png":
		return "image/png", ".png"
	case "image/jpeg":
		return "image/jpeg", ".jpg"
	case "image/jpg":
		return "image/jpg", ".jpg"
	case "image/webp":
		return "image/webp", ".webp"
	case "image/gif":
		return "image/gif", ".gif"
	case "image/svg+xml":
		return "image/svg+xml", ".svg"
	case "audio/wav":
		return "audio/wav", ".wav"
	case "audio/x-wav":
		return "audio/x-wav", ".wav"
	case "audio/mpeg":
		return "audio/mpeg", ".mp3"
	case "audio/ogg":
		return "audio/ogg", ".ogg"
	case "application/pdf":
		return "application/pdf", ".pdf"
	case "text/markdown":
		return "text/markdown", ".md"
	case "":
		return "application/octet-stream", ".bin"
	}

	mediaType, _, err := mime.ParseMediaType(mimeType)
	if err != nil || mediaType == "" {
		mediaType = strings.TrimSpace(strings.ToLower(mimeType))
	}
	ext = extensionForParsedMIME(mediaType)
	if mediaType != "" {
		return mediaType, ext
	}
	return mimeFromExt(ext), ext
}

func extensionForParsedMIME(mediaType string) string {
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
