package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Ashutosh258/SnapCage/internal/api"
	"github.com/Ashutosh258/SnapCage/internal/metrics"
	"github.com/Ashutosh258/SnapCage/internal/runtime"
	"github.com/Ashutosh258/SnapCage/internal/session"
	"github.com/Ashutosh258/SnapCage/internal/snapshot"
	"github.com/Ashutosh258/SnapCage/internal/testutil"
)

const sandboxImage = "python:3.12-alpine"

const seedSQL = `
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE);
CREATE TABLE invoices (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, cents INTEGER NOT NULL);
INSERT INTO users(email) VALUES ('a@example.com'), ('b@example.com'), ('c@example.com');
INSERT INTO invoices(user_id, cents) VALUES (1, 1000), (1, 2500), (2, 990), (3, 15000);
`

type env struct {
	srv     *httptest.Server
	store   *snapshot.Store
	mgr     *session.Manager
	metrics *metrics.Metrics
}

func newEnv(t *testing.T, runner runtime.Runner) *env {
	t.Helper()
	store, err := snapshot.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := session.DefaultConfig()
	cfg.Image = sandboxImage
	mt := metrics.New()
	mgr := session.NewManager(store, runner, cfg, session.WithMetrics(mt))
	srv := httptest.NewServer(api.New(mgr, nil, mt))
	t.Cleanup(func() { srv.Close(); store.Close() })
	return &env{srv: srv, store: store, mgr: mgr, metrics: mt}
}

func (e *env) do(t *testing.T, method, path string, body any, wantStatus int, out any) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, e.srv.URL+path, r)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != wantStatus {
		t.Fatalf("%s %s: status %d want %d: %s", method, path, resp.StatusCode, wantStatus, raw)
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("decode %s: %v", raw, err)
		}
	}
}

// snapshotOfTable dumps a table as a canonical string for exact comparison.
func (e *env) dump(t *testing.T, sid, query string) string {
	t.Helper()
	db, err := e.store.QueryState(sid)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(query)
	if err != nil {
		return "ERR: " + err.Error()
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var sb strings.Builder
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		rows.Scan(ptrs...)
		b, _ := json.Marshal(vals)
		sb.Write(b)
		sb.WriteByte('\n')
	}
	return sb.String()
}

type createResp struct {
	Session  snapshot.Session  `json:"session"`
	Snapshot snapshot.Snapshot `json:"snapshot"`
}

type auditResp struct {
	Entries []snapshot.AuditEntry `json:"entries"`
}

// ---------------------------------------------------------------- unit

func TestAPIFlowWithFakeRunner(t *testing.T) {
	e := newEnv(t, &testutil.SQLRunner{})

	var c createResp
	e.do(t, "POST", "/v1/sessions", map[string]string{"init_sql": seedSQL}, http.StatusCreated, &c)
	sid := c.Session.ID
	before := e.dump(t, sid, "SELECT * FROM invoices ORDER BY id")

	var ex session.ExecResult
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec",
		session.ExecRequest{Cmd: []string{"sql", "DELETE FROM invoices WHERE cents > 1000"}}, http.StatusOK, &ex)
	if got := e.dump(t, sid, "SELECT count(*) FROM invoices"); got != "[2]\n" {
		t.Fatalf("delete not applied: %s", got)
	}

	var rb session.RollbackResult
	e.do(t, "POST", "/v1/sessions/"+sid+"/rollback/"+ex.SnapshotID, nil, http.StatusOK, &rb)
	if after := e.dump(t, sid, "SELECT * FROM invoices ORDER BY id"); after != before {
		t.Fatalf("state not restored:\nbefore=%s\nafter=%s", before, after)
	}

	var a auditResp
	e.do(t, "GET", "/v1/sessions/"+sid+"/audit", nil, http.StatusOK, &a)
	if len(a.Entries) != 3 || a.Entries[1].Action != "exec" || a.Entries[2].Action != "rollback" {
		t.Fatalf("audit: %+v", a.Entries)
	}
}

func TestAPIErrors(t *testing.T) {
	e := newEnv(t, &testutil.SQLRunner{})
	var c createResp
	e.do(t, "POST", "/v1/sessions", nil, http.StatusCreated, &c) // empty body allowed
	sid := c.Session.ID

	e.do(t, "POST", "/v1/sessions/ses_000000000000000000000000/exec", session.ExecRequest{Cmd: []string{"x"}}, http.StatusNotFound, nil)
	e.do(t, "GET", "/v1/sessions/nope/audit", nil, http.StatusNotFound, nil)
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec", map[string]any{}, http.StatusBadRequest, nil)
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec", map[string]any{"cmd": []string{"x"}, "bogus": 1}, http.StatusBadRequest, nil)
	e.do(t, "POST", "/v1/sessions/"+sid+"/rollback/snap_000000000000000000000000", nil, http.StatusNotFound, nil)
	e.do(t, "POST", "/v1/sessions", map[string]string{"init_sql": "garbage"}, http.StatusBadRequest, nil)
	e.do(t, "GET", "/v1/sessions/"+sid+"/exec", nil, http.StatusMethodNotAllowed, nil)
}

// --------------------------------------------------------- integration

// TestIntegrationDestructiveSQLThenRollback runs a real container that
// DROPs a table and DELETEs rows through Python's sqlite3, proves the damage
// is visible both inside a fresh sandbox and on the host, then rolls back
// over HTTP and asserts byte-for-byte logical recovery.
func TestIntegrationDestructiveSQLThenRollback(t *testing.T) {
	docker := testutil.Docker(t, sandboxImage)
	e := newEnv(t, docker)

	var c createResp
	e.do(t, "POST", "/v1/sessions", map[string]string{"init_sql": seedSQL}, http.StatusCreated, &c)
	sid := c.Session.ID
	usersBefore := e.dump(t, sid, "SELECT * FROM users ORDER BY id")
	invoicesBefore := e.dump(t, sid, "SELECT * FROM invoices ORDER BY id")

	destructive := `
import os, sqlite3
db = sqlite3.connect(os.environ["DB_PATH"])
db.execute("DELETE FROM invoices WHERE cents >= 1000")
db.execute("DROP TABLE users")
db.commit()
print("destroyed")
`
	var ex session.ExecResult
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec",
		session.ExecRequest{Cmd: []string{"python", "-c", destructive}}, http.StatusOK, &ex)
	if ex.Status != "ok" || strings.TrimSpace(ex.Result.Stdout) != "destroyed" {
		t.Fatalf("destructive exec failed: %+v", ex)
	}

	// Verify the mutation from inside a *new* sandbox ...
	probe := `
import os, sqlite3
db = sqlite3.connect(os.environ["DB_PATH"])
print(sorted(r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")), db.execute("SELECT count(*) FROM invoices").fetchone()[0])
`
	var p session.ExecResult
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec",
		session.ExecRequest{Cmd: []string{"python", "-c", probe}}, http.StatusOK, &p)
	if got := strings.TrimSpace(p.Result.Stdout); got != "['invoices'] 1" {
		t.Fatalf("probe saw %q (stderr %q)", got, p.Result.Stderr)
	}
	// ... and from the host.
	if got := e.dump(t, sid, "SELECT * FROM users"); !strings.HasPrefix(got, "ERR:") {
		t.Fatalf("users table still exists on host: %s", got)
	}

	// Roll back to the snapshot taken right before the destructive command.
	var rb session.RollbackResult
	e.do(t, "POST", "/v1/sessions/"+sid+"/rollback/"+ex.SnapshotID, nil, http.StatusOK, &rb)

	if got := e.dump(t, sid, "SELECT * FROM users ORDER BY id"); got != usersBefore {
		t.Fatalf("users not recovered:\nwant %s\ngot  %s", usersBefore, got)
	}
	if got := e.dump(t, sid, "SELECT * FROM invoices ORDER BY id"); got != invoicesBefore {
		t.Fatalf("invoices not recovered:\nwant %s\ngot  %s", invoicesBefore, got)
	}

	// The sandbox also sees the restored state.
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec",
		session.ExecRequest{Cmd: []string{"python", "-c", probe}}, http.StatusOK, &p)
	if got := strings.TrimSpace(p.Result.Stdout); got != "['invoices', 'users'] 4" {
		t.Fatalf("post-rollback probe saw %q (stderr %q)", got, p.Result.Stderr)
	}

	var a auditResp
	e.do(t, "GET", "/v1/sessions/"+sid+"/audit", nil, http.StatusOK, &a)
	var actions []string
	for _, en := range a.Entries {
		actions = append(actions, en.Action+":"+en.Status)
	}
	want := "session_create:ok exec:ok exec:ok rollback:ok exec:ok"
	if strings.Join(actions, " ") != want {
		t.Fatalf("audit trail = %v, want %s", actions, want)
	}
	if a.Entries[3].SnapshotID != ex.SnapshotID {
		t.Fatalf("rollback entry references %s, want %s", a.Entries[3].SnapshotID, ex.SnapshotID)
	}
}

// TestIntegrationTimeoutViaAPI verifies `sleep 30` is killed by the timeout
// and the kill is reported and audited.
func TestIntegrationTimeoutViaAPI(t *testing.T) {
	docker := testutil.Docker(t, sandboxImage)
	e := newEnv(t, docker)

	var c createResp
	e.do(t, "POST", "/v1/sessions", nil, http.StatusCreated, &c)

	start := time.Now()
	var ex session.ExecResult
	e.do(t, "POST", "/v1/sessions/"+c.Session.ID+"/exec",
		session.ExecRequest{Cmd: []string{"sleep", "30"}, TimeoutMS: 2000}, http.StatusOK, &ex)
	if elapsed := time.Since(start); elapsed > 15*time.Second {
		t.Fatalf("request took %s; timeout not enforced", elapsed)
	}
	if ex.Status != "timeout" || !ex.Result.TimedOut {
		t.Fatalf("expected timeout, got %+v", ex)
	}

	var a auditResp
	e.do(t, "GET", "/v1/sessions/"+c.Session.ID+"/audit", nil, http.StatusOK, &a)
	last := a.Entries[len(a.Entries)-1]
	if last.Action != "exec" || last.Status != "timeout" {
		t.Fatalf("timeout not audited: %+v", last)
	}
}
