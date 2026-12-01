package mcp

import (
	"encoding/json"

	"github.com/Ashutosh258/SnapCage/internal/session"
)

// Limits advertised in the schemas and enforced by the handlers. They sit at
// or inside sandboxd's own ceilings, so a schema-valid call is never rejected
// downstream for its limits.
const (
	maxInitSQL    = 1 << 20
	maxCmdArgs    = 256
	maxTimeoutSec = 120
	minMemoryMB   = 6
	maxMemoryMB   = 1024
)

// Tool is an MCP tool definition.
type Tool struct {
	Name        string          `json:"name"`
	Title       string          `json:"title"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
	Annotations map[string]any  `json:"annotations,omitempty"`
}

var toolDefs = []Tool{
	{
		Name:  "create_session",
		Title: "Create sandbox session",
		Description: "Create an isolated session with its own SQLite database (seeded by optional init_sql) " +
			"and a baseline snapshot. Returns session_id for the other tools.",
		InputSchema: json.RawMessage(`{
  "type": "object",
  "properties": {
    "init_sql": {"type": "string", "maxLength": 1048576, "description": "SQL run once to seed the session database before the baseline snapshot."}
  },
  "additionalProperties": false
}`),
		Annotations: map[string]any{"readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false},
	},
	{
		Name:  "exec_in_sandbox",
		Title: "Run command in sandbox",
		Description: "Run an argv command in a fresh, network-less, resource-capped container with the session database " +
			"at $DB_PATH (/workspace/state.db). The database is snapshotted first; the returned snapshot_id undoes the " +
			"command via rollback_session. Commands matching destructive patterns (DROP TABLE, DELETE without WHERE, " +
			"rm -rf, ...) are refused unless confirm_destructive is true, which requires prior human approval. " +
			"Each session has a fixed execution budget.",
		InputSchema: json.RawMessage(`{
  "type": "object",
  "properties": {
    "session_id": {"type": "string", "pattern": "^ses_[0-9a-f]{24}$"},
    "cmd": {
      "type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 256,
      "description": "argv, e.g. [\"python\", \"-c\", \"...\"]; no shell unless you pass [\"sh\", \"-c\", \"...\"]."
    },
    "timeout_sec": {"type": "integer", "minimum": 1, "maximum": 120, "description": "Wall-clock limit; default 10."},
    "memory_mb": {"type": "integer", "minimum": 6, "maximum": 1024, "description": "Memory cap; default 256."},
    "confirm_destructive": {"type": "boolean", "default": false, "description": "Set true ONLY after a human approved this exact destructive command."}
  },
  "required": ["session_id", "cmd"],
  "additionalProperties": false
}`),
		Annotations: map[string]any{"readOnlyHint": false, "destructiveHint": true, "idempotentHint": false, "openWorldHint": false},
	},
	{
		Name:        "rollback_session",
		Title:       "Roll back session database",
		Description: "Atomically restore the session database to a snapshot. A safety snapshot of the current state is taken first, so a rollback can itself be undone.",
		InputSchema: json.RawMessage(`{
  "type": "object",
  "properties": {
    "session_id": {"type": "string", "pattern": "^ses_[0-9a-f]{24}$"},
    "snapshot_id": {"type": "string", "pattern": "^snap_[0-9a-f]{24}$"}
  },
  "required": ["session_id", "snapshot_id"],
  "additionalProperties": false
}`),
		Annotations: map[string]any{"readOnlyHint": false, "destructiveHint": false, "idempotentHint": true, "openWorldHint": false},
	},
	{
		Name:        "get_audit_log",
		Title:       "Get session audit log",
		Description: "Return the session's append-only audit trail (creates, execs, rollbacks, deletes) in chronological order.",
		InputSchema: json.RawMessage(`{
  "type": "object",
  "properties": {
    "session_id": {"type": "string", "pattern": "^ses_[0-9a-f]{24}$"}
  },
  "required": ["session_id"],
  "additionalProperties": false
}`),
		Annotations: map[string]any{"readOnlyHint": true, "openWorldHint": false},
	},
}

func execRequest(a execArgs) session.ExecRequest {
	req := session.ExecRequest{Cmd: a.Cmd}
	if a.TimeoutSec != nil {
		req.TimeoutMS = int64(*a.TimeoutSec) * 1000
	}
	if a.MemoryMB != nil {
		req.MemoryMB = int64(*a.MemoryMB)
	}
	return req
}
