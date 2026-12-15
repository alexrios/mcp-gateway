package blobs

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/policy"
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

func TestStorePermissionsAndOldestFirstPruning(t *testing.T) {
	t.Parallel()

	blobDir := filepath.Join(t.TempDir(), "secure-blobs")
	// Max per-blob 200B, max total dir 250B.
	store, err := NewStoreWithLimit(blobDir, 200, 250)
	if err != nil {
		t.Fatalf("NewStoreWithLimit: %v", err)
	}

	// Verify 0700 directory permission.
	dirInfo, err := os.Stat(store.Dir())
	if err != nil {
		t.Fatalf("stat blob dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Errorf("blob dir perm = %04o, want 0700", perm)
	}

	// Write 3 distinct 100-byte blobs with strictly increasing mtimes so pruning order is deterministic.
	p1 := bytes.Repeat([]byte("1"), 100)
	p2 := bytes.Repeat([]byte("2"), 100)
	p3 := bytes.Repeat([]byte("3"), 100)

	ref1, err := store.Put("text/plain", p1)
	if err != nil {
		t.Fatalf("Put 1: %v", err)
	}
	// Verify 0600 file permission on written blob.
	fileInfo, err := os.Stat(filepath.Join(store.Dir(), ref1.Path))
	if err != nil {
		t.Fatalf("stat blob 1: %v", err)
	}
	if perm := fileInfo.Mode().Perm(); perm != 0o600 {
		t.Errorf("blob file perm = %04o, want 0600", perm)
	}

	baseTime := time.Now().Add(-10 * time.Minute)
	if err := os.Chtimes(filepath.Join(store.Dir(), ref1.Path), baseTime, baseTime); err != nil {
		t.Fatalf("chtimes blob 1: %v", err)
	}

	ref2, err := store.Put("text/plain", p2)
	if err != nil {
		t.Fatalf("Put 2: %v", err)
	}
	t2 := baseTime.Add(1 * time.Minute)
	if err := os.Chtimes(filepath.Join(store.Dir(), ref2.Path), t2, t2); err != nil {
		t.Fatalf("chtimes blob 2: %v", err)
	}

	// Total is now 200B <= 250B, so both blob 1 and blob 2 exist.
	if _, _, err := store.Read(ref1.Path); err != nil {
		t.Fatalf("blob 1 should still exist before exceeding limit: %v", err)
	}

	// Put 3 pushes total to 300B > 250B -> oldest blob (ref1) must be pruned, ref2 and ref3 kept.
	ref3, err := store.Put("text/plain", p3)
	if err != nil {
		t.Fatalf("Put 3: %v", err)
	}

	if _, _, err := store.Read(ref1.Path); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected oldest blob 1 to be pruned (ErrNotFound), got %v", err)
	}
	if _, _, err := store.Read(ref2.Path); err != nil {
		t.Fatalf("expected blob 2 to survive pruning, got %v", err)
	}
	if got, _, err := store.Read(ref3.Path); err != nil || !bytes.Equal(got, p3) {
		t.Fatalf("expected newly written blob 3 to survive pruning, err=%v", err)
	}

	// Edge case: a single blob larger than maxTotalBytes (but <= maxBlobBytes) must NEVER prune itself!
	tinyCapStore, err := NewStoreWithLimit(filepath.Join(t.TempDir(), "tiny"), 200, 50)
	if err != nil {
		t.Fatalf("NewStoreWithLimit tiny: %v", err)
	}
	bigRef, err := tinyCapStore.Put("text/plain", bytes.Repeat([]byte("X"), 120))
	if err != nil {
		t.Fatalf("Put bigRef: %v", err)
	}
	if got, _, err := tinyCapStore.Read(bigRef.Path); err != nil || len(got) != 120 {
		t.Fatalf("newly written blob must never be pruned by its own Put: err=%v len=%d", err, len(got))
	}
}

func TestReadOversizedBlobRejectedBeforeAlloc(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	const maxBlob = 64
	store, err := NewStoreWithLimit(dir, maxBlob, 1<<20)
	if err != nil {
		t.Fatalf("NewStoreWithLimit: %v", err)
	}

	// Exact boundary (len == maxBlob) succeeds.
	exactData := bytes.Repeat([]byte("E"), maxBlob)
	exactRef, err := store.Put("text/plain", exactData)
	if err != nil {
		t.Fatalf("Put exact boundary: %v", err)
	}
	got, _, err := store.Read(exactRef.Path)
	if err != nil || !bytes.Equal(got, exactData) {
		t.Fatalf("Read exact boundary failed: err=%v len=%d", err, len(got))
	}

	// Write a large file directly on disk under a valid SHA-256 filename (> maxBlob).
	oversized := bytes.Repeat([]byte("O"), 1<<20) // 1 MiB vs 64B cap
	sum := sha256.Sum256(oversized)
	bigName := hex.EncodeToString(sum[:]) + ".bin"
	bigPath := filepath.Join(store.Dir(), bigName)
	if err := os.WriteFile(bigPath, oversized, 0o600); err != nil {
		t.Fatalf("WriteFile oversized: %v", err)
	}

	if _, _, err := store.Read(bigName); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("expected ErrTooLarge on oversized disk blob, got %v", err)
	}

	// Also test readFileBounded directly when sizeHint understates actual size (e.g. file grew after Stat).
	f, err := os.Open(bigPath)
	if err != nil {
		t.Fatalf("open oversized: %v", err)
	}
	defer f.Close()
	buf, err := readFileBounded(f, 0, maxBlob)
	if err != nil {
		t.Fatalf("readFileBounded unexpected err: %v", err)
	}
	if int64(len(buf)) != maxBlob+1 {
		t.Fatalf("readFileBounded read %d bytes, want strictly capped %d", len(buf), maxBlob+1)
	}
}

func TestSymlinkDigestFilenameRejectedOnReadAndDedupPut(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	outsideDir := t.TempDir()
	store, err := NewStoreWithLimit(dir, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("NewStoreWithLimit: %v", err)
	}

	outsideSecret := filepath.Join(outsideDir, "secret.txt")
	payload := []byte("outside-secret-payload")
	if err := os.WriteFile(outsideSecret, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	digestName := hex.EncodeToString(sum[:]) + ".txt"

	// 1. Live symlink named <valid-sha256>.txt pointing outside store dir must be rejected on Read.
	if err := os.Symlink(outsideSecret, filepath.Join(store.Dir(), digestName)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Read(digestName); !errors.Is(err, policy.ErrPathTraversal) {
		t.Fatalf("Read live symlink digest: expected policy.ErrPathTraversal, got %v", err)
	}

	// 2. Dangling symlink named <valid-sha256>.bin pointing outside store dir must be rejected on Read.
	danglingName := strings.Repeat("b", 64) + ".bin"
	if err := os.Symlink(filepath.Join(outsideDir, "missing.bin"), filepath.Join(store.Dir(), danglingName)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Read(danglingName); !errors.Is(err, policy.ErrPathTraversal) {
		t.Fatalf("Read dangling symlink digest: expected policy.ErrPathTraversal, got %v", err)
	}

	// 3. Previously verified blob swapped on disk for an escaping symlink must be rejected on dedup Put.
	legitData := []byte("legit-cached-blob")
	ref, err := store.Put("text/plain", legitData)
	if err != nil {
		t.Fatalf("Put legit: %v", err)
	}
	legitPath := filepath.Join(store.Dir(), ref.Path)
	if err := os.Remove(legitPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideSecret, legitPath); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put("text/plain", legitData); !errors.Is(err, policy.ErrPathTraversal) {
		t.Fatalf("Put dedup over escaping symlink: expected policy.ErrPathTraversal, got %v", err)
	}
}

func TestDedupPrepopulatedDirAndConcurrentPruning(t *testing.T) {
	t.Parallel()

	// 1. Pre-populated directory: fresh Store lazily discovers existing bytes on first real Put and prunes oldest.
	dir := t.TempDir()
	seedStore, err := NewStoreWithLimit(dir, 1024, 1<<20)
	if err != nil {
		t.Fatalf("seed NewStoreWithLimit: %v", err)
	}
	baseTime := time.Now().Add(-20 * time.Minute)
	var refs []Ref
	for i := 0; i < 3; i++ {
		data := bytes.Repeat([]byte{byte('a' + i)}, 100)
		ref, err := seedStore.Put("text/plain; charset=utf-8", data)
		if err != nil {
			t.Fatalf("seed Put %d: %v", i, err)
		}
		if ref.MimeType != "text/plain" || !strings.HasSuffix(ref.Path, ".txt") {
			t.Fatalf("MIME parameter stripping mismatch: %+v", ref)
		}
		ts := baseTime.Add(time.Duration(i) * time.Minute)
		if err := os.Chtimes(filepath.Join(seedStore.Dir(), ref.Path), ts, ts); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}

	// Open a fresh Store with tighter maxTotalBytes=250B; first real Put (100B) pushes total to 400B
	// and must evict the 2 oldest pre-existing blobs (refs[0], refs[1]), keeping refs[2] and refNew.
	tightStore, err := NewStoreWithLimit(dir, 1024, 250)
	if err != nil {
		t.Fatalf("tight NewStoreWithLimit: %v", err)
	}
	refNew, err := tightStore.Put("text/plain", bytes.Repeat([]byte("z"), 100))
	if err != nil {
		t.Fatalf("tight Put: %v", err)
	}
	if _, _, err := tightStore.Read(refs[0].Path); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected oldest pre-existing blob 0 pruned, got %v", err)
	}
	if _, _, err := tightStore.Read(refs[1].Path); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected second oldest pre-existing blob 1 pruned, got %v", err)
	}
	if _, _, err := tightStore.Read(refs[2].Path); err != nil {
		t.Fatalf("expected newest pre-existing blob 2 kept, got %v", err)
	}
	if _, _, err := tightStore.Read(refNew.Path); err != nil {
		t.Fatalf("expected new blob kept, got %v", err)
	}

	// 2. Dedup rewrite recovery if blob file is externally deleted, plus MIME alias update.
	if err := os.Remove(filepath.Join(tightStore.Dir(), refNew.Path)); err != nil {
		t.Fatal(err)
	}
	recovered, err := tightStore.Put("text/plain", bytes.Repeat([]byte("z"), 100))
	if err != nil {
		t.Fatalf("Put recovery after external delete: %v", err)
	}
	if recovered.Path != refNew.Path {
		t.Fatalf("recovered path %q != %q", recovered.Path, refNew.Path)
	}
	if _, _, err := tightStore.Read(recovered.Path); err != nil {
		t.Fatalf("Read recovered blob failed: %v", err)
	}

	// 3. Concurrent writes + reads under aggressive pruning with -race.
	concStore, err := NewStoreWithLimit(t.TempDir(), 512, 1024)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				payload := []byte(fmt.Sprintf("worker-%02d-iter-%02d-%s", id, i, strings.Repeat("x", 180)))
				ref, err := concStore.Put("application/json", payload)
				if err != nil {
					t.Errorf("concurrent Put: %v", err)
					return
				}
				// Dedup put of same content right away.
				if _, err := concStore.Put("application/json", payload); err != nil {
					t.Errorf("concurrent dedup Put: %v", err)
					return
				}
				// Read may succeed or hit ErrNotFound if pruned by a sibling worker; never ErrDigestMismatch!
				if got, _, err := concStore.Read(ref.Path); err == nil {
					if !bytes.Equal(got, payload) {
						t.Errorf("concurrent Read payload mismatch")
					}
				} else if !errors.Is(err, ErrNotFound) {
					t.Errorf("concurrent Read unexpected err: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()

	// Final disk occupancy must strictly respect maxTotalBytes (1024B).
	entries, err := os.ReadDir(concStore.Dir())
	if err != nil {
		t.Fatal(err)
	}
	var finalBytes int64
	for _, e := range entries {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".mcpgw-blob-") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		finalBytes += info.Size()
	}
	if finalBytes > 1024 {
		t.Fatalf("final directory occupancy %d exceeds maxTotalBytes 1024", finalBytes)
	}
}

func TestBlobIndexOldestFirstEvictionAndExternalDeleteResync(t *testing.T) {
	t.Parallel()

	// 1. Sequential eviction over 20 writes at cap=500B (100B per blob): exact newest 5 survive.
	store, err := NewStoreWithLimit(t.TempDir(), 1024, 500)
	if err != nil {
		t.Fatalf("NewStoreWithLimit: %v", err)
	}
	var allRefs []Ref
	for i := 0; i < 20; i++ {
		payload := bytes.Repeat([]byte{byte('a' + i)}, 100)
		ref, err := store.Put("text/plain", payload)
		if err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
		allRefs = append(allRefs, ref)
		// Ensure distinct nanosecond timestamps across fast writes.
		time.Sleep(50 * time.Microsecond)
	}
	for i, ref := range allRefs {
		_, _, err := store.Read(ref.Path)
		if i < 15 {
			if !errors.Is(err, ErrNotFound) {
				t.Errorf("blob %d (%s) should have been evicted, got err=%v", i, ref.Path, err)
			}
		} else {
			if err != nil {
				t.Errorf("blob %d (%s) should have survived, got err=%v", i, ref.Path, err)
			}
		}
	}

	// 2. External deletion self-healing resync: deleting oldest 2 blobs externally
	// must trigger resync on eviction instead of needlessly evicting surviving blob 3.
	resyncStore, err := NewStoreWithLimit(t.TempDir(), 1024, 350)
	if err != nil {
		t.Fatalf("NewStoreWithLimit resync: %v", err)
	}
	r1, err := resyncStore.Put("text/plain", bytes.Repeat([]byte("1"), 100))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Microsecond)
	r2, err := resyncStore.Put("text/plain", bytes.Repeat([]byte("2"), 100))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Microsecond)
	r3, err := resyncStore.Put("text/plain", bytes.Repeat([]byte("3"), 100))
	if err != nil {
		t.Fatal(err)
	}
	// Externally remove r1 and r2; only r3 (100B) remains on disk.
	if err := os.Remove(filepath.Join(resyncStore.Dir(), r1.Path)); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(resyncStore.Dir(), r2.Path)); err != nil {
		t.Fatal(err)
	}

	// Writing r4 (100B) makes in-memory index think total=400B > 350B, hits ErrNotExist on r1,
	// rebuilds from disk (200B <= 350B), and preserves BOTH r3 and r4!
	r4, err := resyncStore.Put("text/plain", bytes.Repeat([]byte("4"), 100))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := resyncStore.Read(r3.Path); err != nil {
		t.Fatalf("expected r3 to survive after external-delete resync, got %v", err)
	}
	if _, _, err := resyncStore.Read(r4.Path); err != nil {
		t.Fatalf("expected r4 to survive, got %v", err)
	}
	resyncStore.pruneMu.Lock()
	gotTotal := resyncStore.idxTotalBytes
	resyncStore.pruneMu.Unlock()
	if gotTotal != 200 {
		t.Fatalf("expected resynced idxTotalBytes=200, got %d", gotTotal)
	}
}
