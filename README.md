# SnapCage — Stage 1

A local control plane ("Git for backend state") that runs AI-agent commands in disposable,
network-less containers against a per-session SQLite database. Every command is preceded by a
snapshot, so you can roll back anything it did.

## Layout

```
cmd/sandboxd/        HTTP server entrypoint (flags + env config)
internal/runtime/    Docker SDK runner: CPU/memory/pids caps, no network, timeout kill
internal/snapshot/   Session DBs, VACUUM INTO snapshots, atomic rollback, append-only audit log
internal/session/    Orchestration: per-session lock → snapshot → run → audit
internal/api/        net/http (Go 1.22 pattern routing) JSON handlers
internal/testutil/   Shared test helpers (Docker-free SQL runner, Docker probe)
```

## Run

```sh
go run ./cmd/sandboxd -data-dir ./data          # needs a running Docker daemon
# or: docker compose up --build
```

```sh
curl -X POST localhost:8080/v1/sessions -d '{"init_sql":"CREATE TABLE t(x); INSERT INTO t VALUES (1);"}'
curl -X POST localhost:8080/v1/sessions/$SID/exec \
     -d '{"cmd":["python","-c","import sqlite3,os; c=sqlite3.connect(os.environ[\"DB_PATH\"]); c.execute(\"DROP TABLE t\"); c.commit()"], "timeout_ms":5000}'
curl -X POST localhost:8080/v1/sessions/$SID/rollback/$SNAPSHOT_ID_FROM_EXEC
curl localhost:8080/v1/sessions/$SID/audit
curl localhost:8080/v1/sessions/$SID/snapshots
```

`exec` accepts `cmd` (argv array, no shell unless you pass `["sh","-c",...]`), plus optional
`timeout_ms`, `memory_mb`, `cpus`, each capped by server maxima. The session DB appears in the
sandbox at `/workspace/state.db` (`$DB_PATH`).

A command that fails, times out, or is OOM-killed still returns HTTP 200; the outcome is in
`status` (`ok | nonzero_exit | timeout | oom`). Non-2xx means the control plane failed.

## Test

```sh
go test ./...            # unit + Docker integration (integration skips if no daemon)
go test -short ./...     # unit only
```

## Design trade-offs

- **SQLite file snapshots instead of Postgres schema clones.** One file per session makes
  snapshot/rollback trivially correct and free to run. The cost is O(DB size) per snapshot, so
  this suits small agent DBs; Postgres/CoW-filesystem snapshots are the Stage 2 path for big ones.
- **`VACUUM INTO` for snapshots, not a raw file copy.** If a sandbox is SIGKILLed mid-transaction
  it leaves a hot journal; going through SQLite rolls that back first, so a snapshot never captures
  a torn write.
- **Rollback = verify SHA-256 → copy to temp → fsync → rename.** Rename in one directory is atomic,
  so readers see the old or the restored DB, never a mix. Stale `-journal`/`-wal` files are removed
  first so SQLite can't "recover" them on top of the restored file. Each rollback first takes a
  `pre-rollback` safety snapshot, so a rollback can itself be undone.
- **Rollback-journal mode, not WAL, for session DBs.** WAL needs shared-memory mmap, which breaks
  across the host/VM boundary of Docker Desktop bind mounts.
- **Snapshots live outside the mounted workspace.** The sandbox can't read or tamper with its own
  restore points.
- **Append-only audit enforced by the database.** `BEFORE UPDATE/DELETE` triggers abort, so even a
  bug in the control plane can't rewrite history. Each exec is logged once, after it finishes; if
  the control plane crashes mid-run, that exec is missing from the log (but its pre-exec snapshot
  still exists).
- **One command at a time per session.** A per-session mutex makes snapshot → run → audit atomic
  relative to other requests. Different sessions run in parallel.
- **Container hardening:** `NetworkMode: none`, read-only rootfs, 16 MB noexec `/tmp` tmpfs,
  `CapDrop: ALL`, `no-new-privileges`, pids limit, swap disabled, output capped at 1 MiB per stream.
  On Linux the sandbox runs as the invoking uid:gid so it can write the bind mount without
  capabilities.
- **Pure-Go SQLite (`modernc.org/sqlite`).** No CGO, so it cross-compiles and builds a static image.
- **docker-compose mounts the Docker socket.** That gives sandboxd root-equivalent control of the
  host. That comes with any Docker-driven control plane, and sandboxes never get the socket.
  `SANDBOXD_HOST_DATA_DIR` translates bind-mount paths because sandboxes are sibling containers.
