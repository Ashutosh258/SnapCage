package session_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Ashutosh258/SnapCage/internal/session"
	"github.com/Ashutosh258/SnapCage/internal/snapshot"
	"github.com/Ashutosh258/SnapCage/internal/testutil"
)

func newManager(t *testing.T) (*session.Manager, *snapshot.Store, *testutil.SQLRunner) {
	t.Helper()
	store, err := snapshot.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	r := &testutil.SQLRunner{}
	return session.NewManager(store, r, session.DefaultConfig()), store, r
}

func userCount(t *testing.T, store *snapshot.Store, sid string) int {
	t.Helper()
	db, err := store.QueryState(sid)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	return testutil.CountRows(t, db, "users")
}

func TestExecSnapshotsBeforeMutationAndRollbackRestores(t *testing.T) {
	ctx := context.Background()
	m, store, runner := newManager(t)
	created, err := m.CreateSession(ctx, session.CreateRequest{
		InitSQL: `CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO users(name) VALUES ('a'),('b');`,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.Session.ID

	ex, err := m.Exec(ctx, sid, session.ExecRequest{Cmd: []string{"sql", "DROP TABLE users"}})
	if err != nil {
		t.Fatal(err)
	}
	if ex.Status != "ok" || ex.SnapshotID == "" {
		t.Fatalf("exec: %+v", ex)
	}
	if n := userCount(t, store, sid); n != -1 {
		t.Fatalf("DROP not applied, users=%d", n)
	}

	// The sandbox saw the workspace mounted at /workspace, with DB_PATH set.
	spec := runner.Calls[0]
	if spec.Mounts[0].ContainerPath != "/workspace" || spec.Mounts[0].HostPath != store.WorkspaceDir(sid) {
		t.Fatalf("bad mount: %+v", spec.Mounts)
	}

	rb, err := m.Rollback(ctx, sid, ex.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	if n := userCount(t, store, sid); n != 2 {
		t.Fatalf("rollback did not restore, users=%d", n)
	}

	// Rollback is itself reversible via the safety snapshot.
	if _, err := m.Rollback(ctx, sid, rb.SafetySnapshotID); err != nil {
		t.Fatal(err)
	}
	if n := userCount(t, store, sid); n != -1 {
		t.Fatalf("undo-rollback failed, users=%d", n)
	}

	audit, err := m.Audit(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"session_create", "exec", "rollback", "rollback"}
	if len(audit) != len(want) {
		t.Fatalf("audit len %d: %+v", len(audit), audit)
	}
	for i, a := range want {
		if audit[i].Action != a {
			t.Fatalf("audit[%d]=%s want %s", i, audit[i].Action, a)
		}
	}
	if audit[1].Command != `["sql","DROP TABLE users"]` || audit[1].SnapshotID != ex.SnapshotID || *audit[1].ExitCode != 0 {
		t.Fatalf("exec audit entry: %+v", audit[1])
	}
	if audit[2].SnapshotID != ex.SnapshotID {
		t.Fatalf("rollback audit entry: %+v", audit[2])
	}
}

func TestFailedCommandIsAuditedNotAnError(t *testing.T) {
	ctx := context.Background()
	m, _, _ := newManager(t)
	c, _ := m.CreateSession(ctx, session.CreateRequest{})
	ex, err := m.Exec(ctx, c.Session.ID, session.ExecRequest{Cmd: []string{"sql", "SELECT * FROM nope"}})
	if err != nil {
		t.Fatal(err)
	}
	if ex.Status != "nonzero_exit" || ex.Result.ExitCode != 1 {
		t.Fatalf("%+v", ex)
	}
	audit, _ := m.Audit(ctx, c.Session.ID)
	if audit[len(audit)-1].Status != "nonzero_exit" {
		t.Fatalf("%+v", audit)
	}
}

func TestInputValidation(t *testing.T) {
	ctx := context.Background()
	m, _, _ := newManager(t)
	c, _ := m.CreateSession(ctx, session.CreateRequest{})
	sid := c.Session.ID

	bad := []session.ExecRequest{
		{},
		{Cmd: []string{""}},
		{Cmd: []string{"sql", "x"}, TimeoutMS: -1},
		{Cmd: []string{"sql", "x"}, TimeoutMS: 10 * 60 * 1000},
		{Cmd: []string{"sql", "x"}, MemoryMB: 1 << 20},
		{Cmd: []string{"sql", "x"}, MemoryMB: 1},
		{Cmd: []string{"sql", "x"}, CPUs: 64},
	}
	for _, req := range bad {
		if _, err := m.Exec(ctx, sid, req); !session.IsInputError(err) {
			t.Errorf("%+v: want input error, got %v", req, err)
		}
	}
	if _, err := m.CreateSession(ctx, session.CreateRequest{InitSQL: "NOT SQL"}); !session.IsInputError(err) {
		t.Errorf("bad init_sql: %v", err)
	}
	if _, err := m.Exec(ctx, "ses_000000000000000000000000", session.ExecRequest{Cmd: []string{"sql", "x"}}); !errors.Is(err, session.ErrNotFound) {
		t.Errorf("unknown session: %v", err)
	}
	if _, err := m.Rollback(ctx, sid, "snap_000000000000000000000000"); !errors.Is(err, session.ErrNotFound) {
		t.Errorf("unknown snapshot: %v", err)
	}
}

func TestHostDataDirTranslation(t *testing.T) {
	ctx := context.Background()
	store, err := snapshot.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	r := &testutil.SQLRunner{}
	cfg := session.DefaultConfig()
	cfg.HostDataDir = "/host/data/"
	m := session.NewManager(store, r, cfg)
	c, _ := m.CreateSession(ctx, session.CreateRequest{})
	m.Exec(ctx, c.Session.ID, session.ExecRequest{Cmd: []string{"noop"}})
	want := "/host/data/sessions/" + c.Session.ID + "/workspace"
	if got := r.Calls[0].Mounts[0].HostPath; got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}
