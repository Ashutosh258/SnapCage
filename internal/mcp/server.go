// Package mcp implements a Model Context Protocol server (JSON-RPC 2.0 over
// newline-delimited stdio) that exposes sandboxd to AI agents through four
// typed tools, behind a policy gate:
//
//   - a per-session execution budget, counted from sandboxd's own audit log
//     so it survives MCP restarts and covers execs made by any client;
//   - a destructive-command guard that refuses DROP/TRUNCATE/rm -rf/... unless
//     the call carries confirm_destructive: true, returning a structured
//     refusal the agent can surface to a human.
//
// Messages are handled strictly one at a time, so two calls can never both
// slip under the same budget.
package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
)

const (
	ServerName    = "snapcage-mcp"
	ServerVersion = "0.2.0"

	latestProtocol = "2025-06-18"

	DefaultAPIURL   = "http://localhost:8080"
	DefaultMaxExecs = 20
)

var supportedProtocols = []string{"2025-06-18", "2025-03-26", "2024-11-05"}

// JSON-RPC 2.0 error codes.
const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
)

// Config configures a Server.
type Config struct {
	APIURL             string
	MaxExecsPerSession int
	HTTPClient         *http.Client
	Logger             *slog.Logger // diagnostics; must not write to stdout
}

// Server is an MCP server bound to one sandboxd instance.
type Server struct {
	client   *Client
	maxExecs int
	log      *slog.Logger
}

func NewServer(cfg Config) *Server {
	if cfg.APIURL == "" {
		cfg.APIURL = DefaultAPIURL
	}
	if cfg.MaxExecsPerSession <= 0 {
		cfg.MaxExecsPerSession = DefaultMaxExecs
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Server{client: NewClient(cfg.APIURL, cfg.HTTPClient), maxExecs: cfg.MaxExecsPerSession, log: cfg.Logger}
}

// ------------------------------------------------------------- transport

// Serve reads one JSON-RPC message per line from r and writes one response
// per line to w until r is exhausted or ctx is cancelled.
func (s *Server) Serve(ctx context.Context, r io.Reader, w io.Writer) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 8<<20)
	bw := bufio.NewWriter(w)
	for sc.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		resp := s.HandleMessage(ctx, line)
		if resp == nil {
			continue // notification
		}
		bw.Write(resp)
		bw.WriteByte('\n')
		if err := bw.Flush(); err != nil {
			return err
		}
	}
	return sc.Err()
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// HandleMessage processes one raw JSON-RPC message and returns the encoded
// response, or nil for notifications.
func (s *Server) HandleMessage(ctx context.Context, msg []byte) []byte {
	null := json.RawMessage("null")
	if len(msg) > 0 && msg[0] == '[' {
		return encode(rpcResponse{ID: null, Error: &rpcError{Code: codeInvalidRequest, Message: "batch requests are not supported"}})
	}
	var req rpcRequest
	if err := json.Unmarshal(msg, &req); err != nil {
		return encode(rpcResponse{ID: null, Error: &rpcError{Code: codeParseError, Message: "parse error: " + err.Error()}})
	}
	isNotification := len(req.ID) == 0
	if req.JSONRPC != "2.0" || req.Method == "" {
		if isNotification {
			return nil
		}
		return encode(rpcResponse{ID: req.ID, Error: &rpcError{Code: codeInvalidRequest, Message: `expected jsonrpc "2.0" and a method`}})
	}

	result, rerr := s.dispatch(ctx, req)
	if isNotification {
		return nil // JSON-RPC: never answer a notification, even on error
	}
	if rerr != nil {
		return encode(rpcResponse{ID: req.ID, Error: rerr})
	}
	return encode(rpcResponse{ID: req.ID, Result: result})
}

func encode(r rpcResponse) []byte {
	r.JSONRPC = "2.0"
	b, err := json.Marshal(r)
	if err != nil {
		b, _ = json.Marshal(rpcResponse{JSONRPC: "2.0", ID: r.ID, Error: &rpcError{Code: -32603, Message: "internal error: " + err.Error()}})
	}
	return b
}

func (s *Server) dispatch(ctx context.Context, req rpcRequest) (any, *rpcError) {
	switch req.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &p)
		version := latestProtocol
		if slices.Contains(supportedProtocols, p.ProtocolVersion) {
			version = p.ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": version,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": ServerName, "version": ServerVersion},
			"instructions": fmt.Sprintf("SnapCage runs commands in network-less, resource-capped containers against a "+
				"per-session SQLite DB at $DB_PATH. Every exec returns a snapshot_id that rollback_session can restore. "+
				"Each session may run at most %d commands. Destructive commands require confirm_destructive=true, "+
				"which you must only set after a human has approved the exact command.", s.maxExecs),
		}, nil
	case "notifications/initialized", "notifications/cancelled":
		return nil, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		return map[string]any{"tools": toolDefs}, nil
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil || p.Name == "" {
			return nil, &rpcError{Code: codeInvalidParams, Message: "tools/call requires a tool name"}
		}
		h, ok := s.handlers()[p.Name]
		if !ok {
			return nil, &rpcError{Code: codeInvalidParams, Message: "unknown tool: " + p.Name}
		}
		if len(p.Arguments) == 0 || string(p.Arguments) == "null" {
			p.Arguments = json.RawMessage("{}")
		}
		return h(ctx, p.Arguments), nil
	default:
		return nil, &rpcError{Code: codeMethodNotFound, Message: "method not found: " + req.Method}
	}
}

// ----------------------------------------------------------------- tools

// ToolResult is the MCP CallToolResult shape.
type ToolResult struct {
	Content           []TextContent `json:"content"`
	StructuredContent any           `json:"structuredContent,omitempty"`
	IsError           bool          `json:"isError,omitempty"`
}

type TextContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// Refusal is returned (with isError) when the policy gate blocks a call.
type Refusal struct {
	Refused  bool               `json:"refused"`
	Reason   string             `json:"reason"` // budget_exhausted | confirmation_required
	Message  string             `json:"message"`
	Matches  []DestructiveMatch `json:"matches,omitempty"`
	ExecUsed int                `json:"execs_used,omitempty"`
	ExecMax  int                `json:"max_execs,omitempty"`
}

func result(v any, isError bool) ToolResult {
	b, _ := json.MarshalIndent(v, "", "  ")
	return ToolResult{Content: []TextContent{{Type: "text", Text: string(b)}}, StructuredContent: v, IsError: isError}
}

func failure(err error) ToolResult {
	var api *APIError
	if errors.As(err, &api) {
		return result(api, true)
	}
	return result(map[string]string{"error": err.Error()}, true)
}

type toolHandler func(ctx context.Context, args json.RawMessage) ToolResult

func (s *Server) handlers() map[string]toolHandler {
	return map[string]toolHandler{
		"create_session":   s.createSession,
		"exec_in_sandbox":  s.execInSandbox,
		"rollback_session": s.rollbackSession,
		"get_audit_log":    s.getAuditLog,
	}
}

var (
	sessionIDRe  = regexp.MustCompile(`^ses_[0-9a-f]{24}$`)
	snapshotIDRe = regexp.MustCompile(`^snap_[0-9a-f]{24}$`)
)

// decodeArgs enforces the same rules as the advertised JSON schemas: known
// fields only, correct types. Range/pattern checks live in each handler.
func decodeArgs(raw json.RawMessage, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	return nil
}

func invalid(format string, a ...any) ToolResult {
	return result(map[string]string{"error": "invalid arguments: " + fmt.Sprintf(format, a...)}, true)
}

type createArgs struct {
	InitSQL string `json:"init_sql"`
}

func (s *Server) createSession(ctx context.Context, raw json.RawMessage) ToolResult {
	var a createArgs
	if err := decodeArgs(raw, &a); err != nil {
		return invalid("%v", err)
	}
	if len(a.InitSQL) > maxInitSQL {
		return invalid("init_sql exceeds %d bytes", maxInitSQL)
	}
	res, err := s.client.CreateSession(ctx, a.InitSQL)
	if err != nil {
		return failure(err)
	}
	return result(map[string]any{
		"session_id":           res.Session.ID,
		"baseline_snapshot_id": res.Snapshot.ID,
		"created_at":           res.Session.CreatedAt,
		"max_execs":            s.maxExecs,
	}, false)
}

type execArgs struct {
	SessionID          string   `json:"session_id"`
	Cmd                []string `json:"cmd"`
	TimeoutSec         *int     `json:"timeout_sec"`
	MemoryMB           *int     `json:"memory_mb"`
	ConfirmDestructive bool     `json:"confirm_destructive"`
}

func (s *Server) execInSandbox(ctx context.Context, raw json.RawMessage) ToolResult {
	var a execArgs
	if err := decodeArgs(raw, &a); err != nil {
		return invalid("%v", err)
	}
	switch {
	case !sessionIDRe.MatchString(a.SessionID):
		return invalid("session_id must match %s", sessionIDRe)
	case len(a.Cmd) == 0 || len(a.Cmd) > maxCmdArgs || a.Cmd[0] == "":
		return invalid("cmd must be 1..%d strings with a non-empty first element", maxCmdArgs)
	case a.TimeoutSec != nil && (*a.TimeoutSec < 1 || *a.TimeoutSec > maxTimeoutSec):
		return invalid("timeout_sec must be in [1, %d]", maxTimeoutSec)
	case a.MemoryMB != nil && (*a.MemoryMB < minMemoryMB || *a.MemoryMB > maxMemoryMB):
		return invalid("memory_mb must be in [%d, %d]", minMemoryMB, maxMemoryMB)
	}

	// Budget gate: the audit log is the source of truth.
	audit, err := s.client.Audit(ctx, a.SessionID)
	if err != nil {
		return failure(err)
	}
	used := 0
	for _, e := range audit {
		if e.Action == "exec" {
			used++
		}
	}
	if used >= s.maxExecs {
		s.log.Warn("exec refused: budget exhausted", "session", a.SessionID, "used", used)
		return result(Refusal{
			Refused: true, Reason: "budget_exhausted", ExecUsed: used, ExecMax: s.maxExecs,
			Message: fmt.Sprintf("session %s has used %d of %d allowed executions; create a new session or ask a human to raise MAX_EXECS_PER_SESSION", a.SessionID, used, s.maxExecs),
		}, true)
	}

	// Destructive-command gate.
	if matches := FindDestructive(a.Cmd); len(matches) > 0 && !a.ConfirmDestructive {
		s.log.Warn("exec refused: confirmation required", "session", a.SessionID, "rules", len(matches))
		return result(Refusal{
			Refused: true, Reason: "confirmation_required", Matches: matches,
			Message: "this command matches destructive patterns and was NOT executed. Show the command and matches to a human; " +
				"only if they approve, call exec_in_sandbox again with confirm_destructive: true.",
		}, true)
	}

	req := execRequest(a)
	res, err := s.client.Exec(ctx, a.SessionID, req)
	if err != nil {
		return failure(err)
	}
	used++
	return result(map[string]any{
		"status":      res.Status,
		"exit_code":   res.Result.ExitCode,
		"stdout":      res.Result.Stdout,
		"stderr":      res.Result.Stderr,
		"duration_ms": res.Result.DurationMS,
		"timed_out":   res.Result.TimedOut,
		"oom_killed":  res.Result.OOMKilled,
		"snapshot_id": res.SnapshotID,
		"undo":        "rollback_session(session_id, snapshot_id) restores the database to just before this command",
		"budget":      map[string]int{"used": used, "max": s.maxExecs, "remaining": s.maxExecs - used},
	}, false)
}

type rollbackArgs struct {
	SessionID  string `json:"session_id"`
	SnapshotID string `json:"snapshot_id"`
}

func (s *Server) rollbackSession(ctx context.Context, raw json.RawMessage) ToolResult {
	var a rollbackArgs
	if err := decodeArgs(raw, &a); err != nil {
		return invalid("%v", err)
	}
	if !sessionIDRe.MatchString(a.SessionID) {
		return invalid("session_id must match %s", sessionIDRe)
	}
	if !snapshotIDRe.MatchString(a.SnapshotID) {
		return invalid("snapshot_id must match %s", snapshotIDRe)
	}
	res, err := s.client.Rollback(ctx, a.SessionID, a.SnapshotID)
	if err != nil {
		return failure(err)
	}
	return result(res, false)
}

type auditArgs struct {
	SessionID string `json:"session_id"`
}

func (s *Server) getAuditLog(ctx context.Context, raw json.RawMessage) ToolResult {
	var a auditArgs
	if err := decodeArgs(raw, &a); err != nil {
		return invalid("%v", err)
	}
	if !sessionIDRe.MatchString(a.SessionID) {
		return invalid("session_id must match %s", sessionIDRe)
	}
	entries, err := s.client.Audit(ctx, a.SessionID)
	if err != nil {
		return failure(err)
	}
	return result(map[string]any{"session_id": a.SessionID, "entries": entries}, false)
}
