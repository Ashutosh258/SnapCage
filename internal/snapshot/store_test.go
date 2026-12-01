package snapshot

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/Ashutosh258/SnapCage/internal/testutil"
)

const seed = `
CREATE TABLE users  (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, total REAL);
INSERT INTO users(name) VALUES ('ada'), ('grace'), ('linus');
INSERT INTO orders(user_id, total) VALUES (1, 9.5), (2, 20), (3, 1.25), (1, 4);
`

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func newSeededSession(t *testing.T, s *Store) Session {
	t.Helper()
	sess, err := s.CreateSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ApplySQL(context.Background(), sess.ID, seed); err != nil {
		t.Fatal(err)
	}
	return sess
}

func counts(t *testing.T, s *Store, sid string) (users, orders int) {
	t.Helper()
	db, err := s.QueryState(sid)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	return testutil.CountRows(t, db, "users"), testutil.CountRows(t, db, "orders")
}

func TestSnapshotThenRollbackRestoresDestructiveChanges(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	sess := newSeededSession(t, s)

	snap, err := s.CreateSnapshot(ctx, sess.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	if snap.SizeBytes == 0 || len(snap.SHA256) != 64 {
		t.Fatalf("unexpected snapshot metadata: %+v", snap)
	}

	if err := s.ApplySQL(ctx, sess.ID, `DELETE FROM orders WHERE total > 5; DROP TABLE users;`); err != nil {
		t.Fatal(err)
	}
	if u, o := counts(t, s, sess.ID); u != -1 || o != 2 {
		t.Fatalf("mutation not applied: users=%d orders=%d", u, o)
	}

	if err := s.Rollback(ctx, sess.ID, snap.ID); err != nil {
		t.Fatal(err)
	}
	if u, o := counts(t, s, sess.ID); u != 3 || o != 4 {
		t.Fatalf("rollback incomplete: users=%d orders=%d", u, o)
	}

	// The snapshot is reusable: mutate again and roll back again.
	if err := s.ApplySQL(ctx, sess.ID, `DELETE FROM users`); err != nil {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx, sess.ID, snap.ID); err != nil {
		t.Fatal(err)
	}
	if u, _ := counts(t, s, sess.ID); u != 3 {
		t.Fatalf("second rollback: users=%d", u)
	}
}

func TestRollbackClearsStaleJournal(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	sess := newSeededSession(t, s)
	snap, err := s.CreateSnapshot(ctx, sess.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	journal := s.StatePath(sess.ID) + "-journal"
	if err := os.WriteFile(journal, []byte("left behind by a SIGKILLed writer"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx, sess.ID, snap.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(journal); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("journal still present: %v", err)
	}
	if u, _ := counts(t, s, sess.ID); u != 3 {
		t.Fatalf("users=%d", u)
	}
}

func TestRollbackRejectsTamperedSnapshot(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	sess := newSeededSession(t, s)
	snap, err := s.CreateSnapshot(ctx, sess.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(s.snapshotPath(sess.ID, snap.ID), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte("tamper"))
	f.Close()

	if err := s.Rollback(ctx, sess.ID, snap.ID); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
}

func TestSnapshotsAreScopedToTheirSession(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	a := newSeededSession(t, s)
	b := newSeededSession(t, s)
	snapA, err := s.CreateSnapshot(ctx, a.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx, b.ID, snapA.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-session rollback: want ErrNotFound, got %v", err)
	}
}

func TestMalformedIDsAreRejected(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	sess := newSeededSession(t, s)
	for _, id := range []string{"", "../../etc", "snap_xyz", "ses_" + "0123456789abcdef01234567", sess.ID + "/.."} {
		if err := s.Rollback(ctx, sess.ID, id); !errors.Is(err, ErrNotFound) {
			t.Errorf("Rollback(%q): want ErrNotFound, got %v", id, err)
		}
	}
	if _, err := s.GetSession(ctx, "../"+sess.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetSession traversal: %v", err)
	}
}

func TestAuditLogIsAppendOnly(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	sess := newSeededSession(t, s)
	code := 0
	for _, action := range []string{"exec", "rollback", "exec"} {
		if _, err := s.AppendAudit(ctx, AuditEntry{SessionID: sess.ID, Action: action, Status: "ok", ExitCode: &code}); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := s.ListAudit(ctx, sess.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 3 || entries[0].Action != "exec" || entries[1].Action != "rollback" {
		t.Fatalf("unexpected entries: %+v", entries)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Seq <= entries[i-1].Seq {
			t.Fatalf("not chronological: %+v", entries)
		}
	}

	if _, err := s.metaDB().Exec(`UPDATE audit_log SET status = 'forged'`); err == nil {
		t.Fatal("UPDATE on audit_log succeeded")
	}
	if _, err := s.metaDB().Exec(`DELETE FROM audit_log`); err == nil {
		t.Fatal("DELETE on audit_log succeeded")
	}
	after, _ := s.ListAudit(ctx, sess.ID)
	if len(after) != 3 || after[0].Status != "ok" {
		t.Fatalf("audit log was modified: %+v", after)
	}
}

func TestStorePersistsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	sess, _ := s.CreateSession(ctx)
	snap, err := s.CreateSnapshot(ctx, sess.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	s.Close()

	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if _, err := s2.GetSnapshot(ctx, sess.ID, snap.ID); err != nil {
		t.Fatalf("snapshot lost after reopen: %v", err)
	}
}

func TestDeleteSessionSoftDeletesAndRemovesFiles(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	keep := newSeededSession(t, s)
	gone := newSeededSession(t, s)
	snap, err := s.CreateSnapshot(ctx, gone.ID, "test")
	if err != nil {
		t.Fatal(err)
	}

	deleted, err := s.DeleteSession(ctx, gone.ID)
	if err != nil || deleted.DeletedAt == nil {
		t.Fatalf("delete: %+v %v", deleted, err)
	}
	if _, err := s.GetSession(ctx, gone.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetSession after delete: %v", err)
	}
	if l, err := s.LookupSession(ctx, gone.ID); err != nil || l.DeletedAt == nil {
		t.Fatalf("LookupSession after delete: %+v %v", l, err)
	}
	if _, err := s.GetSnapshot(ctx, gone.ID, snap.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("snapshot survived delete: %v", err)
	}
	if _, err := os.Stat(s.WorkspaceDir(gone.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("workspace survived delete: %v", err)
	}
	if _, err := s.DeleteSession(ctx, gone.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("double delete: %v", err)
	}
	if n, _ := s.CountActiveSessions(ctx); n != 1 {
		t.Fatalf("active sessions = %d, want 1", n)
	}
	if u, _ := counts(t, s, keep.ID); u != 3 {
		t.Fatalf("other session affected: users=%d", u)
	}
}
