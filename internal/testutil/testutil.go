// Package testutil holds helpers shared by tests across packages.
package testutil

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Ashutosh258/SnapCage/internal/runtime"

	_ "modernc.org/sqlite"
)

// SQLRunner is a deterministic, Docker-free runtime.Runner for unit tests.
// It treats Cmd = ["sql", "<script>"] as "run this script against the
// mounted state.db", which exercises the exact same snapshot/rollback path as
// a real sandbox mutating the DB. Any other command fails with exit code 127.
type SQLRunner struct {
	Calls []runtime.Spec
}

func (r *SQLRunner) CreateAndRun(ctx context.Context, spec runtime.Spec, limits runtime.Limits) (runtime.Result, error) {
	r.Calls = append(r.Calls, spec)
	start := time.Now()
	if len(spec.Cmd) != 2 || spec.Cmd[0] != "sql" {
		return runtime.Result{ExitCode: 127, Stderr: "unknown command"}, nil
	}
	if len(spec.Mounts) != 1 {
		return runtime.Result{}, errors.New("expected exactly one mount")
	}
	db, err := sql.Open("sqlite", filepath.Join(spec.Mounts[0].HostPath, "state.db"))
	if err != nil {
		return runtime.Result{}, err
	}
	defer db.Close()
	res := runtime.Result{ContainerID: "fake"}
	if _, err := db.ExecContext(ctx, spec.Cmd[1]); err != nil {
		res.ExitCode, res.Stderr = 1, err.Error()
	}
	res.DurationMS = time.Since(start).Milliseconds()
	return res, nil
}

// Docker returns a live Docker runner with img present, or skips the test
// when running with -short or when no daemon is reachable. With
// SNAPCAGE_REQUIRE_DOCKER=1 (set in CI) a missing daemon fails the test
// instead, so integration coverage can never silently disappear.
func Docker(t *testing.T, img string) *runtime.Docker {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test: skipped with -short")
	}
	if os.Getenv("SNAPCAGE_SKIP_DOCKER") != "" {
		t.Skip("SNAPCAGE_SKIP_DOCKER set")
	}
	unavailable := t.Skipf
	if os.Getenv("SNAPCAGE_REQUIRE_DOCKER") != "" {
		unavailable = t.Fatalf
	}
	d, err := runtime.NewDocker()
	if err != nil {
		unavailable("docker client unavailable: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.Ping(ctx); err != nil {
		d.Close()
		unavailable("docker daemon unreachable: %v", err)
	}
	pullCtx, cancelPull := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancelPull()
	if err := d.EnsureImage(pullCtx, img); err != nil {
		d.Close()
		t.Fatalf("ensure image %s: %v", img, err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// CountRows returns SELECT count(*) FROM table, or -1 if the table is missing.
func CountRows(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var exists int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&exists); err != nil {
		t.Fatalf("check table %s: %v", table, err)
	}
	if exists == 0 {
		return -1
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM "` + table + `"`).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}
