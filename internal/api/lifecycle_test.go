package api_test

import (
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	promtest "github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Ashutosh258/SnapCage/internal/metrics"
	"github.com/Ashutosh258/SnapCage/internal/session"
	"github.com/Ashutosh258/SnapCage/internal/testutil"
)

func TestDeleteSessionReturns404AfterwardsAndEvictsLock(t *testing.T) {
	e := newEnv(t, &testutil.SQLRunner{})

	var c createResp
	e.do(t, "POST", "/v1/sessions", map[string]string{"init_sql": seedSQL}, http.StatusCreated, &c)
	sid := c.Session.ID

	var ex session.ExecResult
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec",
		session.ExecRequest{Cmd: []string{"sql", "DELETE FROM invoices"}}, http.StatusOK, &ex)

	sessionDir := filepath.Join(e.store.DataDir(), "sessions", sid)
	if _, err := os.Stat(sessionDir); err != nil {
		t.Fatalf("session dir missing before delete: %v", err)
	}

	var del session.DeleteResult
	e.do(t, "DELETE", "/v1/sessions/"+sid, nil, http.StatusOK, &del)
	if del.Session.DeletedAt == nil {
		t.Fatalf("delete response lacks deleted_at: %+v", del)
	}

	// Every mutating route now 404s, including a rollback to a snapshot that
	// existed a moment ago, and a second delete.
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec", session.ExecRequest{Cmd: []string{"sql", "SELECT 1"}}, http.StatusNotFound, nil)
	e.do(t, "POST", "/v1/sessions/"+sid+"/rollback/"+ex.SnapshotID, nil, http.StatusNotFound, nil)
	e.do(t, "GET", "/v1/sessions/"+sid+"/snapshots", nil, http.StatusNotFound, nil)
	e.do(t, "DELETE", "/v1/sessions/"+sid, nil, http.StatusNotFound, nil)

	// Files are gone from disk.
	if _, err := os.Stat(sessionDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("session dir still on disk: %v", err)
	}

	// The lock map holds nothing for the deleted session (or anything else,
	// since no request is in flight).
	if e.mgr.HasLock(sid) || e.mgr.TrackedLocks() != 0 {
		t.Fatalf("lock leaked: has=%v tracked=%d", e.mgr.HasLock(sid), e.mgr.TrackedLocks())
	}

	// The audit trail outlives the session and records the deletion.
	var a auditResp
	e.do(t, "GET", "/v1/sessions/"+sid+"/audit", nil, http.StatusOK, &a)
	last := a.Entries[len(a.Entries)-1]
	if last.Action != "session_delete" || last.Status != "ok" || last.Seq != del.AuditSeq {
		t.Fatalf("deletion not audited: %+v", last)
	}

	if got := promtest.ToFloat64(e.metrics.ActiveSessions); got != 0 {
		t.Fatalf("active sessions gauge = %v, want 0", got)
	}
}

func TestLockMapStaysEmptyUnderConcurrency(t *testing.T) {
	e := newEnv(t, &testutil.SQLRunner{})
	var ids []string
	for range 4 {
		var c createResp
		e.do(t, "POST", "/v1/sessions", map[string]string{"init_sql": "CREATE TABLE t(x)"}, http.StatusCreated, &c)
		ids = append(ids, c.Session.ID)
	}

	// send is goroutine-safe: it reports with t.Errorf, never t.Fatal. Execs
	// on sessions being deleted may land before (200) or after (404) the
	// delete; anything else is a bug.
	send := func(method, path, body string) {
		req, _ := http.NewRequest(method, e.srv.URL+path, strings.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("%s %s: %v", method, path, err)
			return
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
			t.Errorf("%s %s: unexpected status %d", method, path, resp.StatusCode)
		}
	}

	var wg sync.WaitGroup
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			send("POST", "/v1/sessions/"+ids[i%len(ids)]+"/exec", `{"cmd":["sql","INSERT INTO t VALUES (1)"]}`)
		}()
	}
	for _, sid := range ids[:2] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			send("DELETE", "/v1/sessions/"+sid, "")
		}()
	}
	wg.Wait()
	if n := e.mgr.TrackedLocks(); n != 0 {
		t.Fatalf("lock map has %d entries after all requests finished", n)
	}
}

func TestMetricsEndpointCountsExecsAndRollbacks(t *testing.T) {
	e := newEnv(t, &testutil.SQLRunner{})

	var c createResp
	e.do(t, "POST", "/v1/sessions", map[string]string{"init_sql": seedSQL}, http.StatusCreated, &c)
	sid := c.Session.ID

	var ok, bad session.ExecResult
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec", session.ExecRequest{Cmd: []string{"sql", "DELETE FROM users"}}, http.StatusOK, &ok)
	e.do(t, "POST", "/v1/sessions/"+sid+"/exec", session.ExecRequest{Cmd: []string{"sql", "SELECT * FROM missing"}}, http.StatusOK, &bad)
	e.do(t, "POST", "/v1/sessions/"+sid+"/rollback/"+ok.SnapshotID, nil, http.StatusOK, nil)

	checks := map[string]float64{
		"ok":      promtest.ToFloat64(e.metrics.ExecTotal.WithLabelValues(metrics.StatusOK)),
		"nonzero": promtest.ToFloat64(e.metrics.ExecTotal.WithLabelValues(metrics.StatusNonzero)),
		"timeout": promtest.ToFloat64(e.metrics.ExecTotal.WithLabelValues(metrics.StatusTimeout)),
		"rb":      promtest.ToFloat64(e.metrics.Rollbacks),
		"active":  promtest.ToFloat64(e.metrics.ActiveSessions),
	}
	want := map[string]float64{"ok": 1, "nonzero": 1, "timeout": 0, "rb": 1, "active": 1}
	for k, v := range want {
		if checks[k] != v {
			t.Errorf("%s = %v, want %v", k, checks[k], v)
		}
	}
	// baseline + 2 pre-exec + 1 pre-rollback snapshots were measured.
	if n := promtest.CollectAndCount(e.metrics.SnapshotSize); n != 1 {
		t.Fatalf("snapshot histogram series = %d", n)
	}

	// And the same numbers are exposed over HTTP in exposition format.
	resp, err := http.Get(e.srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	text := string(body)
	for _, line := range []string{
		`snapcage_exec_total{status="ok"} 1`,
		`snapcage_exec_total{status="nonzero"} 1`,
		`snapcage_exec_total{status="oom"} 0`,
		`snapcage_rollbacks_total 1`,
		`snapcage_active_sessions 1`,
		`snapcage_snapshot_size_bytes_count 4`,
		`snapcage_exec_duration_seconds_count{status="ok"} 1`,
		`snapcage_http_requests_total{code="200",route="POST /v1/sessions/{id}/exec"} 2`,
	} {
		if !strings.Contains(text, line) {
			t.Errorf("/metrics missing %q", line)
		}
	}
}
