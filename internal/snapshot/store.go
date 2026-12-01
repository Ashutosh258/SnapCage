// Package snapshot owns every session's SQLite state file, its point-in-time
// snapshots, and the append-only audit log.
//
// On-disk layout under dataDir:
//
//	meta.db                                control-plane metadata + audit log
//	sessions/<sid>/workspace/state.db      live DB, bind-mounted into sandboxes
//	sessions/<sid>/snapshots/<snap>.db     immutable snapshots (never mounted)
//
// Snapshots live outside the mounted workspace so a sandboxed command can
// never read or tamper with its own restore points.
package snapshot

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver, registers "sqlite"; no CGO needed
)

// StateFile is the name of the live database inside a session workspace.
const StateFile = "state.db"

var (
	ErrNotFound  = errors.New("not found")
	ErrInvalidID = errors.New("invalid id")
	ErrCorrupt   = errors.New("snapshot checksum mismatch")

	idPattern = regexp.MustCompile(`^(ses|snap)_[0-9a-f]{24}$`)
)

// Session is a sandbox with its own isolated database.
type Session struct {
	ID        string     `json:"id"`
	CreatedAt time.Time  `json:"created_at"`
	DeletedAt *time.Time `json:"deleted_at,omitempty"`
}

// Snapshot is an immutable copy of a session's database.
type Snapshot struct {
	ID        string    `json:"id"`
	SessionID string    `json:"session_id"`
	Reason    string    `json:"reason"`
	SHA256    string    `json:"sha256"`
	SizeBytes int64     `json:"size_bytes"`
	CreatedAt time.Time `json:"created_at"`
}

// Store is safe for concurrent use across sessions. Callers must serialise
// operations on the *same* session (see session.Manager), because snapshot and
// rollback require that nothing else is writing state.db at that moment.
type Store struct {
	dataDir string
	meta    *sql.DB
	now     func() time.Time
}

// Open creates dataDir if needed and migrates the metadata database.
func Open(dataDir string) (*Store, error) {
	abs, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(abs, "sessions"), 0o755); err != nil {
		return nil, err
	}
	meta, err := openSQLite(filepath.Join(abs, "meta.db"), "WAL")
	if err != nil {
		return nil, err
	}
	// One connection serialises metadata writes and sidesteps SQLITE_BUSY.
	meta.SetMaxOpenConns(1)
	s := &Store{dataDir: abs, meta: meta, now: func() time.Time { return time.Now().UTC() }}
	if err := s.migrate(context.Background()); err != nil {
		meta.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the metadata database.
func (s *Store) Close() error { return s.meta.Close() }

// DataDir returns the absolute data directory.
func (s *Store) DataDir() string { return s.dataDir }

func (s *Store) migrate(ctx context.Context) error {
	_, err := s.meta.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS sessions (
    id         TEXT PRIMARY KEY,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS snapshots (
    id         TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    reason     TEXT NOT NULL,
    sha256     TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS snapshots_session ON snapshots(session_id, created_at);

CREATE TABLE IF NOT EXISTS audit_log (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id  TEXT NOT NULL REFERENCES sessions(id),
    action      TEXT NOT NULL,
    command     TEXT NOT NULL DEFAULT '',
    snapshot_id TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL,
    exit_code   INTEGER,
    duration_ms INTEGER,
    detail      TEXT NOT NULL DEFAULT '',
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS audit_session ON audit_log(session_id, seq);

-- Append-only: the database itself rejects any rewrite of history.
CREATE TRIGGER IF NOT EXISTS audit_log_no_update BEFORE UPDATE ON audit_log
BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_log_no_delete BEFORE DELETE ON audit_log
BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
`)
	if err != nil {
		return err
	}
	// Stage 2: soft-delete marker. Added with ALTER so Stage 1 meta.db files
	// upgrade in place.
	var has int
	if err := s.meta.QueryRowContext(ctx,
		`SELECT count(*) FROM pragma_table_info('sessions') WHERE name = 'deleted_at'`).Scan(&has); err != nil {
		return err
	}
	if has == 0 {
		_, err = s.meta.ExecContext(ctx, `ALTER TABLE sessions ADD COLUMN deleted_at TEXT`)
	}
	return err
}

// ---------------------------------------------------------------- sessions

// CreateSession allocates an ID, creates the workspace and an empty state DB.
func (s *Store) CreateSession(ctx context.Context) (Session, error) {
	sess := Session{ID: NewID("ses"), CreatedAt: s.now()}
	for _, dir := range []string{s.WorkspaceDir(sess.ID), s.snapshotDir(sess.ID)} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return Session{}, err
		}
	}
	db, err := s.openState(sess.ID)
	if err != nil {
		return Session{}, err
	}
	// Force the file into existence with a valid header.
	if _, err := db.ExecContext(ctx, `PRAGMA user_version = 0`); err != nil {
		db.Close()
		return Session{}, err
	}
	if err := db.Close(); err != nil {
		return Session{}, err
	}
	if _, err := s.meta.ExecContext(ctx, `INSERT INTO sessions(id, created_at) VALUES (?, ?)`,
		sess.ID, fmtTime(sess.CreatedAt)); err != nil {
		return Session{}, err
	}
	return sess, nil
}

// GetSession returns a live session, or ErrNotFound for unknown, malformed
// or deleted IDs.
func (s *Store) GetSession(ctx context.Context, id string) (Session, error) {
	sess, err := s.LookupSession(ctx, id)
	if err == nil && sess.DeletedAt != nil {
		return Session{}, ErrNotFound
	}
	return sess, err
}

// LookupSession is like GetSession but also returns deleted sessions, whose
// audit trail outlives them.
func (s *Store) LookupSession(ctx context.Context, id string) (Session, error) {
	if !validID(id, "ses") {
		return Session{}, ErrNotFound
	}
	var created string
	var deleted sql.NullString
	err := s.meta.QueryRowContext(ctx, `SELECT created_at, deleted_at FROM sessions WHERE id = ?`, id).Scan(&created, &deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, ErrNotFound
	}
	if err != nil {
		return Session{}, err
	}
	sess := Session{ID: id, CreatedAt: parseTime(created)}
	if deleted.Valid {
		t := parseTime(deleted.String)
		sess.DeletedAt = &t
	}
	return sess, nil
}

// DeleteSession marks a session deleted in meta.db, drops its snapshot rows,
// and removes its workspace and snapshot files from disk. The session row is
// kept (soft delete) so the append-only audit log keeps a valid reference.
//
// The DB is marked first: once that commits, every lookup returns
// ErrNotFound, so a failure while removing files can leave orphaned bytes on
// disk but never a half-alive session.
func (s *Store) DeleteSession(ctx context.Context, id string) (Session, error) {
	sess, err := s.GetSession(ctx, id)
	if err != nil {
		return Session{}, err
	}
	now := s.now()
	tx, err := s.meta.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	res, err := tx.ExecContext(ctx, `UPDATE sessions SET deleted_at = ? WHERE id = ? AND deleted_at IS NULL`, fmtTime(now), id)
	if err == nil {
		if n, _ := res.RowsAffected(); n == 0 {
			err = ErrNotFound // lost a race with another delete
		}
	}
	if err == nil {
		_, err = tx.ExecContext(ctx, `DELETE FROM snapshots WHERE session_id = ?`, id)
	}
	if err != nil {
		tx.Rollback()
		return Session{}, err
	}
	if err := tx.Commit(); err != nil {
		return Session{}, err
	}
	sess.DeletedAt = &now
	if err := os.RemoveAll(filepath.Join(s.dataDir, "sessions", id)); err != nil {
		return sess, fmt.Errorf("session deleted but files remain: %w", err)
	}
	return sess, nil
}

// CountActiveSessions returns the number of sessions not yet deleted.
func (s *Store) CountActiveSessions(ctx context.Context) (int, error) {
	var n int
	err := s.meta.QueryRowContext(ctx, `SELECT count(*) FROM sessions WHERE deleted_at IS NULL`).Scan(&n)
	return n, err
}

// ApplySQL runs trusted SQL (e.g. a seed script) against the live state DB
// from the control plane, inside one transaction.
func (s *Store) ApplySQL(ctx context.Context, sessionID, script string) error {
	db, err := s.openState(sessionID)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, script); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

// QueryState opens the live DB read-only-ish for inspection (used by tests and
// operators); the caller must close the returned handle.
func (s *Store) QueryState(sessionID string) (*sql.DB, error) { return s.openState(sessionID) }

// WorkspaceDir is the directory bind-mounted into the sandbox.
func (s *Store) WorkspaceDir(sessionID string) string {
	return filepath.Join(s.dataDir, "sessions", sessionID, "workspace")
}

// StatePath is the live database file.
func (s *Store) StatePath(sessionID string) string {
	return filepath.Join(s.WorkspaceDir(sessionID), StateFile)
}

func (s *Store) snapshotDir(sessionID string) string {
	return filepath.Join(s.dataDir, "sessions", sessionID, "snapshots")
}

func (s *Store) snapshotPath(sessionID, snapID string) string {
	return filepath.Join(s.snapshotDir(sessionID), snapID+".db")
}

func (s *Store) openState(sessionID string) (*sql.DB, error) {
	// Rollback-journal mode, not WAL: WAL needs shared-memory mmap which does
	// not work across the host/VM boundary of Docker Desktop bind mounts.
	return openSQLite(s.StatePath(sessionID), "DELETE")
}

// --------------------------------------------------------------- snapshots

// CreateSnapshot writes a transactionally consistent copy of the session DB.
//
// It uses SQLite's `VACUUM INTO` rather than a raw file copy. If a previous
// sandbox was SIGKILLed mid-transaction it may have left a hot journal next to
// state.db; opening the DB through SQLite rolls that journal back first, so
// the snapshot never captures a torn write.
func (s *Store) CreateSnapshot(ctx context.Context, sessionID, reason string) (Snapshot, error) {
	if _, err := s.GetSession(ctx, sessionID); err != nil {
		return Snapshot{}, err
	}
	snap := Snapshot{ID: NewID("snap"), SessionID: sessionID, Reason: reason, CreatedAt: s.now()}
	dst := s.snapshotPath(sessionID, snap.ID)

	db, err := s.openState(sessionID)
	if err != nil {
		return Snapshot{}, err
	}
	_, err = db.ExecContext(ctx, `VACUUM INTO ?`, dst)
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(dst)
		return Snapshot{}, fmt.Errorf("vacuum into snapshot: %w", err)
	}

	sum, size, err := hashFile(dst)
	if err != nil {
		os.Remove(dst)
		return Snapshot{}, err
	}
	// The checksum is the immutability guarantee: Rollback refuses any
	// snapshot whose bytes no longer match what was recorded here.
	snap.SHA256, snap.SizeBytes = sum, size

	if _, err := s.meta.ExecContext(ctx,
		`INSERT INTO snapshots(id, session_id, reason, sha256, size_bytes, created_at) VALUES (?,?,?,?,?,?)`,
		snap.ID, snap.SessionID, snap.Reason, snap.SHA256, snap.SizeBytes, fmtTime(snap.CreatedAt)); err != nil {
		os.Remove(dst)
		return Snapshot{}, err
	}
	return snap, nil
}

// GetSnapshot looks up a snapshot that belongs to sessionID.
func (s *Store) GetSnapshot(ctx context.Context, sessionID, snapID string) (Snapshot, error) {
	if !validID(sessionID, "ses") || !validID(snapID, "snap") {
		return Snapshot{}, ErrNotFound
	}
	snap := Snapshot{ID: snapID, SessionID: sessionID}
	var created string
	err := s.meta.QueryRowContext(ctx,
		`SELECT reason, sha256, size_bytes, created_at FROM snapshots WHERE id = ? AND session_id = ?`,
		snapID, sessionID).Scan(&snap.Reason, &snap.SHA256, &snap.SizeBytes, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return Snapshot{}, ErrNotFound
	}
	if err != nil {
		return Snapshot{}, err
	}
	snap.CreatedAt = parseTime(created)
	return snap, nil
}

// ListSnapshots returns a session's snapshots oldest-first.
func (s *Store) ListSnapshots(ctx context.Context, sessionID string) ([]Snapshot, error) {
	rows, err := s.meta.QueryContext(ctx,
		`SELECT id, reason, sha256, size_bytes, created_at FROM snapshots WHERE session_id = ? ORDER BY created_at, rowid`,
		sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Snapshot{}
	for rows.Next() {
		snap := Snapshot{SessionID: sessionID}
		var created string
		if err := rows.Scan(&snap.ID, &snap.Reason, &snap.SHA256, &snap.SizeBytes, &created); err != nil {
			return nil, err
		}
		snap.CreatedAt = parseTime(created)
		out = append(out, snap)
	}
	return out, rows.Err()
}

// Rollback atomically replaces the live DB with the given snapshot.
//
// The snapshot is verified against its recorded SHA-256, copied to a temp
// file in the workspace directory, fsynced, and then renamed over state.db.
// Rename within one directory is atomic, so a concurrent reader (or a crash)
// observes either the old database or the restored one, never a mix. Any
// leftover journal from a killed writer is deleted first so SQLite cannot
// "recover" it on top of the restored file.
func (s *Store) Rollback(ctx context.Context, sessionID, snapID string) error {
	snap, err := s.GetSnapshot(ctx, sessionID, snapID)
	if err != nil {
		return err
	}
	src := s.snapshotPath(sessionID, snap.ID)
	sum, _, err := hashFile(src)
	if err != nil {
		return err
	}
	if sum != snap.SHA256 {
		return fmt.Errorf("%w: %s", ErrCorrupt, snap.ID)
	}

	ws := s.WorkspaceDir(sessionID)
	tmp, err := os.CreateTemp(ws, ".restore-*.db")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename

	in, err := os.Open(src)
	if err != nil {
		tmp.Close()
		return err
	}
	_, err = io.Copy(tmp, in)
	in.Close()
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("stage restore: %w", err)
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return err
	}

	live := s.StatePath(sessionID)
	for _, suffix := range []string{"-journal", "-wal", "-shm"} {
		if err := os.Remove(live + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("clear %s: %w", suffix, err)
		}
	}
	if err := os.Rename(tmpName, live); err != nil {
		return fmt.Errorf("swap restore into place: %w", err)
	}
	syncDir(ws)
	return nil
}

// ------------------------------------------------------------------- audit

// AuditEntry is one immutable row of the audit trail.
type AuditEntry struct {
	Seq        int64     `json:"seq"`
	SessionID  string    `json:"session_id"`
	Action     string    `json:"action"` // session_create | exec | rollback
	Command    string    `json:"command,omitempty"`
	SnapshotID string    `json:"snapshot_id,omitempty"`
	Status     string    `json:"status"`
	ExitCode   *int      `json:"exit_code,omitempty"`
	DurationMS *int64    `json:"duration_ms,omitempty"`
	Detail     string    `json:"detail,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// AppendAudit inserts e and returns it with Seq and CreatedAt populated.
func (s *Store) AppendAudit(ctx context.Context, e AuditEntry) (AuditEntry, error) {
	e.CreatedAt = s.now()
	res, err := s.meta.ExecContext(ctx, `
INSERT INTO audit_log(session_id, action, command, snapshot_id, status, exit_code, duration_ms, detail, created_at)
VALUES (?,?,?,?,?,?,?,?,?)`,
		e.SessionID, e.Action, e.Command, e.SnapshotID, e.Status, e.ExitCode, e.DurationMS, e.Detail, fmtTime(e.CreatedAt))
	if err != nil {
		return AuditEntry{}, err
	}
	e.Seq, err = res.LastInsertId()
	return e, err
}

// ListAudit returns a session's audit trail in the order it happened.
func (s *Store) ListAudit(ctx context.Context, sessionID string) ([]AuditEntry, error) {
	rows, err := s.meta.QueryContext(ctx, `
SELECT seq, action, command, snapshot_id, status, exit_code, duration_ms, detail, created_at
FROM audit_log WHERE session_id = ? ORDER BY seq`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AuditEntry{}
	for rows.Next() {
		e := AuditEntry{SessionID: sessionID}
		var exit, dur sql.NullInt64
		var created string
		if err := rows.Scan(&e.Seq, &e.Action, &e.Command, &e.SnapshotID, &e.Status, &exit, &dur, &e.Detail, &created); err != nil {
			return nil, err
		}
		if exit.Valid {
			v := int(exit.Int64)
			e.ExitCode = &v
		}
		if dur.Valid {
			v := dur.Int64
			e.DurationMS = &v
		}
		e.CreatedAt = parseTime(created)
		out = append(out, e)
	}
	return out, rows.Err()
}

// metaDB exposes the metadata DB to in-package tests.
func (s *Store) metaDB() *sql.DB { return s.meta }

// ----------------------------------------------------------------- helpers

// NewID returns prefix_ + 24 random hex chars.
func NewID(prefix string) string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand never fails on supported platforms
	}
	return prefix + "_" + hex.EncodeToString(b[:])
}

// validID guards every ID that reaches a filesystem path (no traversal).
func validID(id, prefix string) bool {
	return idPattern.MatchString(id) && id[:len(prefix)+1] == prefix+"_"
}

func openSQLite(path, journal string) (*sql.DB, error) {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "journal_mode("+journal+")")
	q.Add("_pragma", "foreign_keys(1)")
	q.Add("_pragma", "synchronous(FULL)")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path)+"?"+q.Encode())
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	return db, nil
}

func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// syncDir makes a rename durable on POSIX; directories cannot be fsynced on
// Windows, where NTFS journals the rename itself, so errors are ignored.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}

const timeLayout = time.RFC3339Nano

func fmtTime(t time.Time) string   { return t.UTC().Format(timeLayout) }
func parseTime(s string) time.Time { t, _ := time.Parse(timeLayout, s); return t }
