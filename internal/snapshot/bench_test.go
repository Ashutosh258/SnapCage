package snapshot

import (
	"context"
	"fmt"
	"os"
	"testing"
)

// Run with:
//
//	go test -run='^$' -bench=. -benchmem ./internal/snapshot
//
// Each benchmark runs against databases of increasing size so the per-byte
// cost (MB/s column) and the fixed per-operation overhead are both visible.
var benchSizes = []struct {
	name string
	rows int
}{
	{"rows=1k", 1_000},
	{"rows=10k", 10_000},
	{"rows=100k", 100_000},
}

// benchSession creates a session whose DB holds `rows` rows of ~110 bytes.
func benchSession(b *testing.B, s *Store, rows int) string {
	b.Helper()
	ctx := context.Background()
	sess, err := s.CreateSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	err = s.ApplySQL(ctx, sess.ID, fmt.Sprintf(`
CREATE TABLE items (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < %d)
INSERT INTO items SELECT i, hex(randomblob(48)) FROM c;`, rows))
	if err != nil {
		b.Fatal(err)
	}
	return sess.ID
}

func BenchmarkCreateSnapshot(b *testing.B) {
	for _, size := range benchSizes {
		b.Run(size.name, func(b *testing.B) {
			s, err := Open(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			sid := benchSession(b, s, size.rows)
			ctx := context.Background()

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				snap, err := s.CreateSnapshot(ctx, sid, "bench")
				if err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				if i == 0 {
					b.SetBytes(snap.SizeBytes)
					b.ReportMetric(float64(snap.SizeBytes), "db_bytes")
				}
				// Keep disk usage flat across b.N iterations.
				os.Remove(s.snapshotPath(sid, snap.ID))
				b.StartTimer()
			}
		})
	}
}

func BenchmarkRollback(b *testing.B) {
	for _, size := range benchSizes {
		b.Run(size.name, func(b *testing.B) {
			s, err := Open(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			sid := benchSession(b, s, size.rows)
			ctx := context.Background()
			snap, err := s.CreateSnapshot(ctx, sid, "bench")
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(snap.SizeBytes)

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := s.Rollback(ctx, sid, snap.ID); err != nil {
					b.Fatal(err)
				}
			}
			// After the loop: ResetTimer discards metrics reported before it.
			b.ReportMetric(float64(snap.SizeBytes), "db_bytes")
		})
	}
}
