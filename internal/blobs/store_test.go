package blobs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/alexrios/mcp-gateway/internal/policy"
)

func TestPutReadDeduplicationAndHits(t *testing.T) {
	t.Parallel()

	store, err := NewStore(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	pngBytes := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 1, 2, 3, 4}
	ref1, err := store.Put("image/png", pngBytes)
	if err != nil {
		t.Fatalf("Put (1st): %v", err)
	}
	if !strings.HasSuffix(ref1.Path, ".png") || len(ref1.SHA256) != 64 {
		t.Fatalf("unexpected ref: %+v", ref1)
	}
	if ref1.SizeBytes != int64(len(pngBytes)) || ref1.MimeType != "image/png" {
		t.Fatalf("unexpected ref metadata: %+v", ref1)
	}

	fullPath := filepath.Join(store.Dir(), ref1.Path)
	st1, err := os.Stat(fullPath)
	if err != nil {
		t.Fatalf("stat blob: %v", err)
	}

	// Second Put with identical content deduplicates without rewriting file.
	ref2, err := store.Put("image/png", pngBytes)
	if err != nil {
		t.Fatalf("Put (2nd): %v", err)
	}
	if ref2 != ref1 {
		t.Fatalf("deduplicated ref mismatch: %+v vs %+v", ref2, ref1)
	}
	st2, err := os.Stat(fullPath)
	if err != nil {
		t.Fatalf("stat blob (2nd): %v", err)
	}
	if !st1.ModTime().Equal(st2.ModTime()) {
		t.Fatalf("expected deduplicated blob not to be rewritten unnecessarily")
	}

	// Read verifies SHA-256 and counts verified digest cache hit.
	gotBytes, gotRef, err := store.Read(ref1.Path)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if !bytes.Equal(gotBytes, pngBytes) {
		t.Fatalf("Read bytes mismatch")
	}
	if gotRef != ref1 {
		t.Fatalf("Read ref mismatch: %+v vs %+v", gotRef, ref1)
	}
	if store.Hits() != 1 {
		t.Fatalf("Hits() = %d, want 1", store.Hits())
	}

	// Fresh store reading existing blob from disk: 1st read verifies & caches, 2nd increments hits.
	freshStore, err := NewStore(store.Dir(), 1<<20)
	if err != nil {
		t.Fatalf("NewStore(fresh): %v", err)
	}
	if _, _, err := freshStore.Read(ref1.Path); err != nil {
		t.Fatalf("fresh Read (1st): %v", err)
	}
	if freshStore.Hits() != 0 {
		t.Fatalf("expected 0 hits on cold Read, got %d", freshStore.Hits())
	}
	if _, _, err := freshStore.Read(ref1.Path); err != nil {
		t.Fatalf("fresh Read (2nd): %v", err)
	}
	if freshStore.Hits() != 1 {
		t.Fatalf("expected 1 hit on 2nd Read, got %d", freshStore.Hits())
	}
}

func TestReadTamperDetected(t *testing.T) {
	t.Parallel()

	store, err := NewStore(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	ref, err := store.Put("text/plain", []byte("authentic payload"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Tamper with file on disk after Put.
	if err := os.WriteFile(filepath.Join(store.Dir(), ref.Path), []byte("TAMPERED payload"), 0o644); err != nil {
		t.Fatalf("tamper write: %v", err)
	}

	if _, _, err := store.Read(ref.Path); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("expected ErrDigestMismatch on tampered blob, got %v", err)
	}
}

func TestPathTraversalAndMaxBytesRejected(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	outsideDir := t.TempDir()
	store, err := NewStore(dir, 16)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Max bytes enforced on Put.
	if _, err := store.Put("text/plain", bytes.Repeat([]byte("A"), 32)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("expected ErrTooLarge, got %v", err)
	}

	// Traversal & symlink escapes rejected via policy.SafeJoin.
	if err := os.WriteFile(filepath.Join(outsideDir, "secret.txt"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(store.Dir(), "escape")); err != nil {
		t.Fatal(err)
	}

	badPaths := []string{
		"../secret.txt",
		"/etc/passwd",
		"escape/secret.txt",
		"foo\x00bar.txt",
		"",
	}
	for _, p := range badPaths {
		if _, _, err := store.Read(p); !errors.Is(err, policy.ErrPathTraversal) {
			t.Errorf("Read(%q): expected policy.ErrPathTraversal, got %v", p, err)
		}
	}

	// Non-digest filename rejected with ErrInvalidPath.
	if _, _, err := store.Read("not-a-sha256.txt"); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("expected ErrInvalidPath, got %v", err)
	}

	// Valid digest filename that does not exist returns ErrNotFound.
	missing := strings.Repeat("a", 64) + ".bin"
	if _, _, err := store.Read(missing); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestConcurrentPutAndReadRace(t *testing.T) {
	t.Parallel()

	store, err := NewStore(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := []byte("concurrent-blob-" + string(rune('a'+id%4)))
			ref, err := store.Put("application/octet-stream", payload)
			if err != nil {
				t.Errorf("Put %d: %v", id, err)
				return
			}
			got, _, err := store.Read(ref.Path)
			if err != nil {
				t.Errorf("Read %d: %v", id, err)
				return
			}
			if !bytes.Equal(got, payload) {
				t.Errorf("Read %d mismatch", id)
			}
			_ = store.Hits()
		}(i)
	}
	wg.Wait()
}
