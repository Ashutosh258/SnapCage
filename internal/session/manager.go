// Package session orchestrates the snapshot store and the container runtime:
// every mutation is preceded by a snapshot and followed by an audit entry.
package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Ashutosh258/SnapCage/internal/metrics"
	"github.com/Ashutosh258/SnapCage/internal/runtime"
	"github.com/Ashutosh258/SnapCage/internal/snapshot"
)

// Re-exported so callers (the HTTP layer) need only this package's errors.
var ErrNotFound = snapshot.ErrNotFound

// InputError marks a failure caused by the caller's input (maps to HTTP 400).
type InputError struct{ Err error }

func (e *InputError) Error() string { return e.Err.Error() }
func (e *InputError) Unwrap() error { return e.Err }

func inputErr(format string, a ...any) error { return &InputError{Err: fmt.Errorf(format, a...)} }

// MountPath is where the session workspace appears inside every sandbox.
const MountPath = "/workspace"

// Config controls sandbox defaults and the ceilings callers may request.
type Config struct {
	Image         string
	Defaults      runtime.Limits
	MaxTimeout    time.Duration
	MaxMemory     int64
	MaxCPUs       float64
	ContainerUser string // "uid:gid" for the sandbox process; "" = image default
	// HostDataDir is the data directory as the Docker daemon sees it. Needed
	// only when sandboxd itself runs in a container (docker-compose), where
	// its own path for the data dir differs from the host's.
	HostDataDir string
}

// DefaultConfig is used by cmd/sandboxd unless overridden by flags.
func DefaultConfig() Config {
	return Config{
		Image:         "python:3.12-alpine",
		Defaults:      runtime.DefaultLimits(),
		MaxTimeout:    120 * time.Second,
		MaxMemory:     1 << 30,
		MaxCPUs:       2,
		ContainerUser: runtime.HostUser(),
	}
}

// Manager serialises all work on a given session; different sessions proceed
// in parallel.
type Manager struct {
	store   *snapshot.Store
	runner  runtime.Runner
	cfg     Config
	metrics *metrics.Metrics // nil = no instrumentation

	mu    sync.Mutex
	locks map[string]*sessionLock
}

// sessionLock is reference-counted: an entry lives in Manager.locks only while
// some goroutine holds or waits for it, so the map is bounded by in-flight
// requests rather than by every session ever seen.
type sessionLock struct {
	mu   sync.Mutex
	refs int
}

// Option customises a Manager.
type Option func(*Manager)

// WithMetrics instruments the manager. Passing nil is allowed.
func WithMetrics(mt *metrics.Metrics) Option { return func(m *Manager) { m.metrics = mt } }

func NewManager(store *snapshot.Store, runner runtime.Runner, cfg Config, opts ...Option) *Manager {
	m := &Manager{store: store, runner: runner, cfg: cfg, locks: map[string]*sessionLock{}}
	for _, o := range opts {
		o(m)
	}
	if m.metrics != nil {
		if n, err := store.CountActiveSessions(context.Background()); err == nil {
			m.metrics.SetActiveSessions(n)
		}
	}
	return m
}

func (m *Manager) lock(id string) func() {
	m.mu.Lock()
	l, ok := m.locks[id]
	if !ok {
		l = &sessionLock{}
		m.locks[id] = l
	}
	l.refs++
	m.mu.Unlock()

	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		m.mu.Lock()
		if l.refs--; l.refs == 0 {
			delete(m.locks, id)
		}
		m.mu.Unlock()
	}
}

// TrackedLocks reports how many sessions currently have a lock entry. It is
// zero whenever no request is in flight.
func (m *Manager) TrackedLocks() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.locks)
}

// HasLock reports whether sessionID currently has a lock entry.
func (m *Manager) HasLock(sessionID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.locks[sessionID]
	return ok
}

func (m *Manager) snapshot(ctx context.Context, sessionID, reason string) (snapshot.Snapshot, error) {
	snap, err := m.store.CreateSnapshot(ctx, sessionID, reason)
	if err == nil {
		m.metrics.ObserveSnapshot(snap.SizeBytes)
	}
	return snap, err
}

// execStatus maps a runtime outcome onto the metrics label set.
func execStatus(res runtime.Result) string {
	switch res.Status() {
	case "ok":
		return metrics.StatusOK
	case "timeout":
		return metrics.StatusTimeout
	case "oom":
		return metrics.StatusOOM
	default:
		return metrics.StatusNonzero
	}
}

// ---------------------------------------------------------------- create

type CreateRequest struct {
	// InitSQL optionally seeds the session database before the baseline
	// snapshot is taken. It runs in the control plane, not in a sandbox.
	InitSQL string `json:"init_sql,omitempty"`
}

type CreateResult struct {
	Session    snapshot.Session    `json:"session"`
	Snapshot   snapshot.Snapshot   `json:"snapshot"`
	AuditEntry snapshot.AuditEntry `json:"audit"`
}

func (m *Manager) CreateSession(ctx context.Context, req CreateRequest) (CreateResult, error) {
	sess, err := m.store.CreateSession(ctx)
	if err != nil {
		return CreateResult{}, err
	}
	unlock := m.lock(sess.ID)
	defer unlock()

	if strings.TrimSpace(req.InitSQL) != "" {
		if err := m.store.ApplySQL(ctx, sess.ID, req.InitSQL); err != nil {
			_, _ = m.store.AppendAudit(ctx, snapshot.AuditEntry{
				SessionID: sess.ID, Action: "session_create", Status: "error", Detail: "init_sql: " + err.Error(),
			})
			return CreateResult{}, inputErr("init_sql failed: %v", err)
		}
	}
	snap, err := m.snapshot(ctx, sess.ID, "baseline")
	if err != nil {
		return CreateResult{}, err
	}
	entry, err := m.store.AppendAudit(ctx, snapshot.AuditEntry{
		SessionID: sess.ID, Action: "session_create", SnapshotID: snap.ID, Status: "ok",
	})
	if err != nil {
		return CreateResult{}, err
	}
	m.metrics.AddActiveSessions(1)
	return CreateResult{Session: sess, Snapshot: snap, AuditEntry: entry}, nil
}

// ---------------------------------------------------------------- delete

type DeleteResult struct {
	Session  snapshot.Session `json:"session"`
	AuditSeq int64            `json:"audit_seq"`
}

// DeleteSession removes a session's files and marks it deleted. It waits for
// any in-flight exec/rollback on the session to finish first. Afterwards the
// session 404s everywhere except its audit trail, and its lock entry is gone.
func (m *Manager) DeleteSession(ctx context.Context, sessionID string) (DeleteResult, error) {
	if _, err := m.store.GetSession(ctx, sessionID); err != nil {
		return DeleteResult{}, err
	}
	unlock := m.lock(sessionID)
	defer unlock()

	sess, delErr := m.store.DeleteSession(ctx, sessionID)
	if delErr != nil && sess.DeletedAt == nil {
		return DeleteResult{}, delErr // nothing changed (e.g. concurrent delete won)
	}
	m.metrics.AddActiveSessions(-1)
	entry := snapshot.AuditEntry{SessionID: sessionID, Action: "session_delete", Status: "ok"}
	if delErr != nil {
		entry.Status, entry.Detail = "error", delErr.Error()
	}
	entry, auditErr := m.store.AppendAudit(context.WithoutCancel(ctx), entry)
	if delErr != nil {
		return DeleteResult{}, delErr
	}
	if auditErr != nil {
		return DeleteResult{}, fmt.Errorf("audit: %w", auditErr)
	}
	return DeleteResult{Session: sess, AuditSeq: entry.Seq}, nil
}

// ------------------------------------------------------------------ exec

type ExecRequest struct {
	Cmd       []string `json:"cmd"`
	TimeoutMS int64    `json:"timeout_ms,omitempty"`
	MemoryMB  int64    `json:"memory_mb,omitempty"`
	CPUs      float64  `json:"cpus,omitempty"`
}

type ExecResult struct {
	SessionID  string         `json:"session_id"`
	SnapshotID string         `json:"snapshot_id"` // pre-exec restore point
	AuditSeq   int64          `json:"audit_seq"`
	Status     string         `json:"status"`
	Result     runtime.Result `json:"result"`
}

func (m *Manager) limitsFor(req ExecRequest) (runtime.Limits, error) {
	l := m.cfg.Defaults
	if req.TimeoutMS < 0 || req.MemoryMB < 0 || req.CPUs < 0 {
		return l, inputErr("limits must be non-negative")
	}
	if req.TimeoutMS > 0 {
		l.Timeout = time.Duration(req.TimeoutMS) * time.Millisecond
	}
	if req.MemoryMB > 0 {
		l.MemoryBytes = req.MemoryMB << 20
	}
	if req.CPUs > 0 {
		l.CPUs = req.CPUs
	}
	if l.Timeout > m.cfg.MaxTimeout {
		return l, inputErr("timeout_ms exceeds max %d", m.cfg.MaxTimeout.Milliseconds())
	}
	if l.MemoryBytes > m.cfg.MaxMemory {
		return l, inputErr("memory_mb exceeds max %d", m.cfg.MaxMemory>>20)
	}
	if l.MemoryBytes < 6<<20 {
		return l, inputErr("memory_mb must be at least 6") // Docker's own minimum
	}
	if l.CPUs > m.cfg.MaxCPUs {
		return l, inputErr("cpus exceeds max %g", m.cfg.MaxCPUs)
	}
	return l, nil
}

// Exec snapshots the session, runs the command in a fresh sandbox with the
// session workspace mounted at /workspace, and appends the outcome to the
// audit log. The returned SnapshotID undoes everything the command did.
func (m *Manager) Exec(ctx context.Context, sessionID string, req ExecRequest) (ExecResult, error) {
	if len(req.Cmd) == 0 || req.Cmd[0] == "" {
		return ExecResult{}, inputErr("cmd must be a non-empty array")
	}
	limits, err := m.limitsFor(req)
	if err != nil {
		return ExecResult{}, err
	}
	if _, err := m.store.GetSession(ctx, sessionID); err != nil {
		return ExecResult{}, err
	}

	unlock := m.lock(sessionID)
	defer unlock()

	// Re-checked under the lock (inside CreateSnapshot): a DELETE may have
	// won the race while we waited, in which case this returns ErrNotFound.
	snap, err := m.snapshot(ctx, sessionID, "pre-exec")
	if err != nil {
		return ExecResult{}, fmt.Errorf("pre-exec snapshot: %w", err)
	}

	cmdJSON, _ := json.Marshal(req.Cmd)
	spec := runtime.Spec{
		Image:   m.cfg.Image,
		Cmd:     req.Cmd,
		WorkDir: MountPath,
		User:    m.cfg.ContainerUser,
		Env: []string{
			"DB_PATH=" + MountPath + "/" + snapshot.StateFile,
			"PYTHONDONTWRITEBYTECODE=1",
			"HOME=/tmp",
		},
		Mounts: []runtime.Mount{{HostPath: m.hostPath(m.store.WorkspaceDir(sessionID)), ContainerPath: MountPath}},
	}

	start := time.Now()
	res, runErr := m.runner.CreateAndRun(ctx, spec, limits)
	entry := snapshot.AuditEntry{
		SessionID: sessionID, Action: "exec", Command: string(cmdJSON), SnapshotID: snap.ID,
	}
	if runErr != nil {
		entry.Status, entry.Detail = "error", runErr.Error()
		m.metrics.ObserveExec(metrics.StatusError, time.Since(start))
	} else {
		code, dur := res.ExitCode, res.DurationMS
		entry.Status, entry.ExitCode, entry.DurationMS = res.Status(), &code, &dur
		m.metrics.ObserveExec(execStatus(res), time.Duration(res.DurationMS)*time.Millisecond)
	}
	// Audit even if the caller hung up: the sandbox did run.
	entry, auditErr := m.store.AppendAudit(context.WithoutCancel(ctx), entry)
	if runErr != nil {
		return ExecResult{}, fmt.Errorf("sandbox: %w", runErr)
	}
	if auditErr != nil {
		return ExecResult{}, fmt.Errorf("audit: %w", auditErr)
	}
	return ExecResult{SessionID: sessionID, SnapshotID: snap.ID, AuditSeq: entry.Seq, Status: entry.Status, Result: res}, nil
}

// -------------------------------------------------------------- rollback

type RollbackResult struct {
	SessionID          string `json:"session_id"`
	RestoredSnapshotID string `json:"restored_snapshot_id"`
	// SafetySnapshotID captures the state just before the rollback, so a
	// rollback is itself reversible.
	SafetySnapshotID string `json:"safety_snapshot_id"`
	AuditSeq         int64  `json:"audit_seq"`
}

func (m *Manager) Rollback(ctx context.Context, sessionID, snapID string) (RollbackResult, error) {
	if _, err := m.store.GetSession(ctx, sessionID); err != nil {
		return RollbackResult{}, err
	}
	unlock := m.lock(sessionID)
	defer unlock()

	if _, err := m.store.GetSnapshot(ctx, sessionID, snapID); err != nil {
		return RollbackResult{}, err
	}
	safety, err := m.snapshot(ctx, sessionID, "pre-rollback")
	if err != nil {
		return RollbackResult{}, fmt.Errorf("safety snapshot: %w", err)
	}
	entry := snapshot.AuditEntry{
		SessionID: sessionID, Action: "rollback", SnapshotID: snapID, Status: "ok",
		Detail: "safety_snapshot=" + safety.ID,
	}
	rbErr := m.store.Rollback(ctx, sessionID, snapID)
	if rbErr != nil {
		entry.Status, entry.Detail = "error", entry.Detail+"; "+rbErr.Error()
	}
	entry, auditErr := m.store.AppendAudit(context.WithoutCancel(ctx), entry)
	if rbErr != nil {
		return RollbackResult{}, rbErr
	}
	m.metrics.IncRollbacks()
	if auditErr != nil {
		return RollbackResult{}, fmt.Errorf("audit: %w", auditErr)
	}
	return RollbackResult{SessionID: sessionID, RestoredSnapshotID: snapID, SafetySnapshotID: safety.ID, AuditSeq: entry.Seq}, nil
}

// ----------------------------------------------------------------- reads

// Audit returns the trail for live *and* deleted sessions: history outlives
// the data it describes.
func (m *Manager) Audit(ctx context.Context, sessionID string) ([]snapshot.AuditEntry, error) {
	if _, err := m.store.LookupSession(ctx, sessionID); err != nil {
		return nil, err
	}
	return m.store.ListAudit(ctx, sessionID)
}

func (m *Manager) Snapshots(ctx context.Context, sessionID string) ([]snapshot.Snapshot, error) {
	if _, err := m.store.GetSession(ctx, sessionID); err != nil {
		return nil, err
	}
	return m.store.ListSnapshots(ctx, sessionID)
}

// hostPath translates a path under the local data dir into the path the
// Docker daemon must use for the bind mount.
func (m *Manager) hostPath(local string) string {
	if m.cfg.HostDataDir == "" {
		return local
	}
	rel, err := filepath.Rel(m.store.DataDir(), local)
	if err != nil || strings.HasPrefix(rel, "..") {
		return local
	}
	return strings.TrimRight(m.cfg.HostDataDir, `/\`) + "/" + filepath.ToSlash(rel)
}

// IsInputError reports whether err should be surfaced as a 400.
func IsInputError(err error) bool {
	var ie *InputError
	return errors.As(err, &ie)
}
