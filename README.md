# SnapCage

[![CI](https://github.com/Ashutosh258/SnapCage/actions/workflows/ci.yml/badge.svg)](https://github.com/Ashutosh258/SnapCage/actions/workflows/ci.yml)

**Git for backend state, for AI agents.** SnapCage runs agent commands in disposable, network-less,
resource-capped Docker containers against a per-session SQLite database. Every command is preceded by
a snapshot, so anything an agent does — `DROP TABLE` included — can be rolled back atomically. An MCP
server puts a policy gate in front of it, so agents get an execution budget and need human sign-off for
destructive commands.

Runs 100% locally for ₹0: Go, Docker, SQLite. No paid APIs, no cloud services.

| | |
|---|---|
| **Isolation** | `NetworkMode: none`, read-only rootfs, `CapDrop: ALL`, `no-new-privileges`, CPU/memory/pids caps, no swap, hard timeout kill |
| **Reversibility** | `VACUUM INTO` snapshot before every exec; SHA-256-verified, rename-atomic rollback; rollbacks are themselves undoable |
| **Accountability** | Append-only audit log enforced by SQLite triggers; it outlives deleted sessions |
| **Agent safety** | MCP server with per-session exec budget and `confirm_destructive` gate |
| **Observability** | Prometheus `/metrics`: exec latency/outcomes, rollbacks, snapshot sizes, active sessions |

## Architecture and trust boundaries

```mermaid
flowchart LR
    subgraph untrusted_agent["Untrusted: AI agent"]
        A["LLM agent<br/>(Claude Code, Desktop, ...)"]
    end

    subgraph policy["Policy gate: snapcage-mcp (stdio JSON-RPC)"]
        M["4 typed tools, strict schemas"]
        B{"Exec budget<br/>(from audit log)"}
        D{"Destructive pattern?<br/>needs confirm_destructive"}
        M --> B --> D
    end

    subgraph control["Trusted control plane: sandboxd (HTTP)"]
        API["net/http API"]
        MGR["session.Manager<br/>per-session lock:<br/>snapshot → run → audit"]
        SNAP[("Snapshot store<br/>VACUUM INTO + SHA-256")]
        AUD[("meta.db<br/>append-only audit log")]
        PROM["GET /metrics<br/>Prometheus"]
        API --> MGR
        MGR --> SNAP
        MGR --> AUD
        MGR -.-> PROM
    end

    subgraph untrusted_code["Untrusted: agent code"]
        C["Hardened container<br/>no network · read-only rootfs<br/>CapDrop ALL · cpu/mem/pids caps<br/>timeout SIGKILL"]
        WS[("/workspace/state.db<br/>session DB (bind mount)")]
        C --> WS
    end

    A -- "tools/call" --> M
    D -- "HTTP" --> API
    MGR -- "Docker SDK" --> C
    SNAP <-. "snapshot / restore" .-> WS
```

Snapshots live **outside** the mounted workspace: code in the sandbox can damage the live DB, but
never its restore points. The agent never sees the Docker socket, and sandboxes never see the network.

## Quick start

```sh
go run ./cmd/sandboxd -data-dir ./data            # needs a running Docker daemon
# or: docker compose up --build
```

```sh
curl -X POST localhost:8080/v1/sessions -d '{"init_sql":"CREATE TABLE t(x); INSERT INTO t VALUES (1);"}'
curl -X POST localhost:8080/v1/sessions/$SID/exec \
     -d '{"cmd":["python","-c","import sqlite3,os; c=sqlite3.connect(os.environ[\"DB_PATH\"]); c.execute(\"DROP TABLE t\"); c.commit()"], "timeout_ms":5000}'
curl -X POST localhost:8080/v1/sessions/$SID/rollback/$SNAPSHOT_ID_FROM_EXEC
curl localhost:8080/v1/sessions/$SID/audit
curl -X DELETE localhost:8080/v1/sessions/$SID
curl localhost:8080/metrics
```

| Endpoint | Purpose |
|---|---|
| `POST /v1/sessions` | Create a session (+ optional `init_sql`) and a baseline snapshot |
| `POST /v1/sessions/{id}/exec` | Snapshot, then run `cmd` (argv) in a fresh sandbox; returns the pre-exec `snapshot_id` |
| `POST /v1/sessions/{id}/rollback/{snapshot_id}` | Restore a snapshot (after taking a safety snapshot) |
| `GET /v1/sessions/{id}/audit` | Chronological audit trail (works after deletion) |
| `GET /v1/sessions/{id}/snapshots` | List snapshots |
| `DELETE /v1/sessions/{id}` | Wait for in-flight work, remove files, soft-delete in `meta.db` |
| `GET /metrics` | Prometheus exposition |

A command that fails, times out, or is OOM-killed still returns HTTP 200; its outcome is in
`status` (`ok | nonzero_exit | timeout | oom`). Non-2xx means the control plane itself failed.

### MCP server (for agents)

```sh
go build -o snapcage-mcp ./cmd/snapcage-mcp
```

```json
{ "mcpServers": { "snapcage": {
    "command": "/path/to/snapcage-mcp",
    "env": { "SNAPCAGE_API_URL": "http://localhost:8080", "MAX_EXECS_PER_SESSION": "20" } } } }
```

Tools: `create_session(init_sql?)`, `exec_in_sandbox(session_id, cmd, timeout_sec?, memory_mb?, confirm_destructive?)`,
`rollback_session(session_id, snapshot_id)`, `get_audit_log(session_id)`. All schemas use
`additionalProperties: false`, and the server enforces them (unknown fields, wrong types, out-of-range
limits and malformed IDs are rejected before anything reaches sandboxd).

A policy refusal is a structured result the agent can show a human:

```json
{ "refused": true, "reason": "confirmation_required",
  "matches": [{ "rule": "sql_drop", "snippet": "sql DROP TABLE users" }],
  "message": "this command matches destructive patterns and was NOT executed. ..." }
```

## Layout

```
cmd/sandboxd/        HTTP control plane
cmd/snapcage-mcp/    MCP stdio server (policy gate)
internal/runtime/    Docker SDK runner: caps, no network, timeout kill, OOM detection
internal/snapshot/   Session DBs, VACUUM INTO snapshots, atomic rollback, audit log, soft delete
internal/session/    Orchestration: ref-counted per-session locks → snapshot → run → audit → metrics
internal/api/        net/http (Go 1.22+ pattern routing) JSON handlers + /metrics
internal/mcp/        JSON-RPC 2.0 server, typed tools, budget + destructive-command policy
internal/metrics/    Prometheus instruments on a private registry
internal/testutil/   Docker-free SQL runner, Docker probe
```

## Testing

```sh
go test ./...                 # unit + fake-runner API/MCP tests + real-Docker integration
go test -short ./...          # skip Docker integration
go test -race ./...           # what CI runs (needs CGO + a 64-bit C compiler)
```

Highlights: a real container runs `DROP TABLE` + `DELETE` via Python's `sqlite3`, the damage is
verified from a second container and from the host, then `/rollback` restores it row for row.
`sleep 30` is killed at 2s. OOM, no-network, read-only rootfs, output caps, tampered-snapshot
rejection, append-only triggers, delete-vs-exec races, lock-map eviction and every MCP refusal path
are covered. CI sets `SNAPCAGE_REQUIRE_DOCKER=1`, so Docker tests fail rather than silently skip.

## Benchmarks

`go test -run='^$' -bench=. -benchmem ./internal/snapshot` — DB rows are ~110 bytes each.

| Operation | DB size | Latency / op | Throughput | Allocs / op |
|---|---|---|---|---|
| CreateSnapshot | 1k rows (116 KiB) | 5.7 ms | 21 MB/s | 308 |
| CreateSnapshot | 10k rows (1.0 MiB) | 9.7 ms | 112 MB/s | 799 |
| CreateSnapshot | 100k rows (10.3 MiB) | 59.5 ms | 182 MB/s | 5,830 |
| Rollback | 1k rows (116 KiB) | 1.9 ms | 62 MB/s | 80 |
| Rollback | 10k rows (1.0 MiB) | 3.7 ms | 298 MB/s | 80 |
| Rollback | 100k rows (10.3 MiB) | 22.9 ms | 473 MB/s | 80 |

Measured on an Intel i5-11260H, Windows 11, NTFS SSD, Go 1.26. Both operations fsync, so disk
dominates; expect different absolute numbers on Linux/ext4. A full exec (snapshot + container
create/start/wait/remove + audit) takes about **250–300 ms** on Docker Desktop/WSL2, almost all of
it container lifecycle.

## Where this breaks, and the trade-offs

- **SQLite rollback-journal mode, not WAL.** WAL keeps its index in a shared-memory file
  (`-shm`) that SQLite `mmap`s. Across a Docker Desktop bind mount the host and the container live
  in different kernels (Windows/macOS ↔ Linux VM), so that shared memory is not actually shared, and
  concurrent WAL readers/writers can corrupt the database. `DELETE` journal mode only needs file
  locks and fsync. The cost: writers block readers, and write throughput is lower than WAL. That is
  fine here because a session runs one command at a time. It would not be fine for a session DB
  under concurrent load.
- **Snapshots are O(database size).** `VACUUM INTO` rewrites the whole DB on every exec: about 60 ms
  at 10 MiB, so roughly 6 s at 1 GiB. That suits agent scratch databases, not production-sized
  data. The next step is copy-on-write (reflinks on XFS/Btrfs/APFS, ZFS snapshots, or Postgres
  `CREATE DATABASE ... TEMPLATE`/Neon branching), which makes snapshots O(1).
- **Single-node, in-process locking.** Per-session mutexes (reference-counted, so the map only
  holds in-flight sessions) serialise work inside one `sandboxd` process. Two `sandboxd`
  replicas on shared storage would race. Scaling out needs a distributed lock or lease (Postgres
  advisory locks, etcd, Redis with fencing tokens), or sticky routing of each session to one node.
- **Container cold start dominates latency.** Every exec pays ~250–300 ms of `create → start →
  wait → remove`. That keeps every command on a clean filesystem, but it is slow for chatty agents.
  Options are a pool of pre-created paused containers, or a lighter runtime (gVisor, Firecracker),
  in exchange for more complexity and state that can leak between runs.
- **Docker is the isolation boundary.** Containers share the host kernel. For truly hostile code,
  use gVisor (`--runtime=runsc`) or microVMs. Mounting the Docker socket into `sandboxd`
  (docker-compose) gives it root-equivalent host access. Sandboxes never get the socket.
- **The destructive-command gate is a heuristic speed bump, not a security boundary.** It uses
  regexes over argv, so base64 or string-built SQL can evade it, and the agent itself sets
  `confirm_destructive`. Its job is to put a human in the loop for the obvious cases. Isolation
  plus rollback are what make mistakes recoverable. A stronger design would issue confirmation
  tokens out of band, signed by a human-facing UI.
- **The exec budget is counted from the audit log**, so it survives MCP restarts and covers every
  client. Within one MCP process calls are serialised, but two MCP processes on the same session
  can both pass the check at the boundary (off by at most one per process). Enforcing it inside
  `sandboxd` would close that gap.
- **An exec is audited after it finishes.** If `sandboxd` crashes mid-run, that exec is missing from
  the log, though its pre-exec snapshot remains.

## Design notes

- `VACUUM INTO` goes through SQLite, so a hot journal left by a SIGKILLed sandbox is rolled back
  before the copy. A snapshot never captures a torn write.
- Rollback: verify SHA-256 → copy to temp → fsync → delete stale `-journal`/`-wal` → `rename` over
  `state.db`. Readers see either the old DB or the restored one, never a mix.
- Deletion is a soft delete in `meta.db` (the audit log's foreign keys stay valid). The DB row is
  marked first, so a crash while removing files can leave orphaned bytes but never a half-alive
  session.
- On Linux, sandboxes run as the invoking uid:gid, so they can write the bind mount with every
  capability dropped.
- Pure-Go SQLite (`modernc.org/sqlite`): no CGO in the shipped binaries, and the Docker image is static.
