# Blobs

## Overview
`internal/blobs` implements a zero-SQLite, content-addressed SHA-256 blob store for offloading oversized JSON outputs and binary MCP payloads (images, audio, embedded resources) to disk. It confines all file access under a canonical base directory via `policy.SafeJoinCanonicalStat` / `policy.SafeJoinCanonical`, deduplicates writes in a single stat syscall, performs OOM-safe bounded reads with SHA-256 tamper verification, and bounds total disk usage via a lazy in-memory oldest-first min-heap index.

## Interface
- `[store.go:ErrNotFound]` — sentinel error returned when a requested blob file does not exist.
- `[store.go:ErrTooLarge]` — sentinel error returned when blob content exceeds the configured per-blob byte limit.
- `[store.go:ErrDigestMismatch]` — sentinel error returned when blob bytes read from disk do not match the filename's SHA-256 digest.
- `[store.go:ErrInvalidPath]` — sentinel error returned when a blob filename does not carry a valid 64-character lowercase hex SHA-256 stem.
- `[store.go:Ref]` — descriptor struct (`Path`, `SHA256`, `MimeType`, `SizeBytes`) for a stored blob.
- `[store.go:Store]` — thread-safe content-addressed blob store backed by a single directory.
- `[store.go:NewStore]` — initializes a `Store` with the default total directory cap (`manifest.DefaultMaxBlobDirBytes`).
- `[store.go:NewStoreWithLimit]` — initializes a `Store` with explicit per-blob (`maxBlobBytes`) and total-directory (`maxTotalBytes`) byte limits.
- `[store.go:Store.Dir]` — returns the canonical resolved directory backing the store.
- `[store.go:Store.Put]` — stores bytes under `<sha256>.<ext>`, deduplicating intact verified files without rewrites or pruning, and maintaining the oldest-first directory size cap on new writes.
- `[store.go:Store.Read]` — validates `relPath`, enforces size limits before reading, verifies the SHA-256 digest against the filename, and records verified cache hits.
- `[store.go:Store.Hits]` — returns the cumulative count of verified digest cache hits on `Read`.

## Invariants
- Directory confinement: `Store.dir` is home-expanded, resolved with `filepath.Abs` and `filepath.EvalSymlinks`, and every `Put` and `Read` confines `relPath` via `policy.SafeJoinCanonicalStat` or `policy.SafeJoinCanonical` (`[store.go:NewStoreWithLimit]`, `[store.go:Store.Put]`, `[store.go:Store.Read]`).
- Default fallbacks: empty `dir` defaults to `manifest.DefaultBlobsDir`; non-positive `maxBlobBytes` and `maxTotalBytes` fall back to `manifest.DefaultMaxBlobBytes` and `manifest.DefaultMaxBlobDirBytes` (`[store.go:NewStore]`, `[store.go:NewStoreWithLimit]`).
- Content-addressed naming: blob filenames follow `<sha256>.<ext>` where the stem is exactly 64 lowercase hexadecimal characters; `Read` validates `parseDigestFilename` before filesystem syscalls on normal single-segment paths while preserving `policy.ErrPathTraversal` precedence for traversal, absolute, NUL, or multi-segment symlink paths (`[store.go:Store.Put]`, `[store.go:Store.Read]`, `[store.go:isSingleSegmentRelPath]`, `[store.go:parseDigestFilename]`).
- OOM-safe per-blob size enforcement: `Put` rejects payloads exceeding `maxBytes`; `Read` rejects oversized files early from `leafInfo.Size()` before `os.Open`, re-checks `f.Stat().Size()`, and reads through `io.LimitReader(f, maxBytes+1)` via `[store.go:readFileBounded]` (`[store.go:Store.Put]`, `[store.go:Store.Read]`).
- Tamper detection: `Read` always recomputes SHA-256 over bytes read from disk into a stack `[64]byte` hex buffer, evicting `verified` and returning `ErrDigestMismatch` on mismatch; verified cache hits use a shared `RLock` and skip `mimeFromExt` (`[store.go:Store.Read]`).
- Atomic persistence: writes stream to a `.mcpgw-blob-*` temp file (relying on `os.CreateTemp`'s POSIX `0o600` mode, calling `Chmod` only for non-`0o600` modes), `Sync`, `Close`, and atomically `os.Rename` into place, cleaning up the temp file on failure (`[store.go:atomicWriteFile]`).
- Bounded oldest-first min-heap pruning: `[store.go:Store.recordWriteAndPrune]` lazily initializes an in-memory oldest-first min-heap (`[store.go:Store.rebuildIndexLocked]` via `os.ReadDir` + $O(N)$ Floyd heapify) on the first real write and maintains it in $O(\log N)$ with recycled `blobIndexNode` structs; `[store.go:Store.evictOverCapLocked]` never deletes `keepRelPath`, directories, non-regular files, or `.mcpgw-blob-*` temp files, evicts oldest regular files by `(ModTime, name)` until `idxTotalBytes <= maxTotalBytes`, batch-evicts `verified`, and resyncs automatically from disk if `os.Remove` observes `os.ErrNotExist`.
- Concurrency safety & lock hierarchy: `verified` is guarded by `sync.RWMutex`, the lazy min-heap index and pruning are serialized by `pruneMu` under strict lock order `pruneMu -> mu` (never reversed), and `hits` uses `atomic.Int64` (`[store.go:Store]`, `[store.go:Store.Put]`, `[store.go:Store.Read]`, `[store.go:Store.recordWriteAndPrune]`, `[store.go:Store.evictOverCapLocked]`, `[store.go:Store.Hits]`).

## Side Effects
- Filesystem initialization: creates `Store.dir` with mode `0o700` (`os.MkdirAll`) and resolves symlinks (`[store.go:NewStoreWithLimit]`).
- Disk writes & dedup stat checks: `Put` uses `policy.SafeJoinCanonicalStat` (falling back to `os.Stat` only for confined internal symlinks) to short-circuit verified dedup hits with zero disk writes or pruning; misses write/rename files with mode `0o600` (`[store.go:Store.Put]`, `[store.go:atomicWriteFile]`).
- Disk pruning: `rebuildIndexLocked` scans `Store.dir` (`os.ReadDir`) lazily on the first real write or external-deletion resync, and `evictOverCapLocked` deletes evicted blob files (`os.Remove`) while clearing `verified` (`[store.go:Store.recordWriteAndPrune]`, `[store.go:Store.rebuildIndexLocked]`, `[store.go:Store.evictOverCapLocked]`).
- Disk reads & state updates: `Read` opens and bounded-reads blob files (`os.Open`, `[store.go:readFileBounded]`), updates the in-memory `verified` map, and increments `hits` on verified cache hits (`[store.go:Store.Read]`).

## Verification
- Run: `go test -count=1 ./internal/blobs`
- Run: `go test -race -count=1 ./...`
