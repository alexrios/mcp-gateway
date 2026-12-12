package blobs

import (
	"bytes"
	"encoding/binary"
	"testing"
)

var benchBlobRef Ref
var benchBlobBytes []byte

func BenchmarkBlobs_Put_Dedup16KB_100Files(b *testing.B) {
	dir := b.TempDir()
	st, err := NewStoreWithLimit(dir, 10<<20, 500<<20)
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024) // 16KB
	// Seed 100 distinct blobs in the directory to reflect realistic directory occupancy.
	for i := 0; i < 100; i++ {
		buf := make([]byte, len(payload))
		copy(buf, payload)
		binary.LittleEndian.PutUint64(buf, uint64(i))
		if _, err := st.Put("application/json", buf); err != nil {
			b.Fatal(err)
		}
	}
	// Seed target blob so Put hits dedup path (still runs SafeJoin + os.Stat + pruneIfNeeded ReadDir!).
	if _, err := st.Put("application/json", payload); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ref, err := st.Put("application/json", payload)
		if err != nil {
			b.Fatal(err)
		}
		benchBlobRef = ref
	}
}

func BenchmarkBlobs_Put_New16KB(b *testing.B) {
	dir := b.TempDir()
	st, err := NewStoreWithLimit(dir, 10<<20, 2<<20) // triggers prune once >2MB (~128 files)
	if err != nil {
		b.Fatal(err)
	}
	buf := bytes.Repeat([]byte("abcdefgh01234567"), 1024) // 16KB
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(buf, uint64(i))
		ref, err := st.Put("application/json", buf)
		if err != nil {
			b.Fatal(err)
		}
		benchBlobRef = ref
	}
}

func BenchmarkBlobs_Read_16KB(b *testing.B) {
	dir := b.TempDir()
	st, err := NewStoreWithLimit(dir, 10<<20, 500<<20)
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024) // 16KB
	ref, err := st.Put("application/json", payload)
	if err != nil {
		b.Fatal(err)
	}

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		data, r, err := st.Read(ref.Path)
		if err != nil {
			b.Fatal(err)
		}
		benchBlobBytes = data
		benchBlobRef = r
	}
}
