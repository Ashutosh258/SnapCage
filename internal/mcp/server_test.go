package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Ashutosh258/SnapCage/internal/api"
	"github.com/Ashutosh258/SnapCage/internal/mcp"
	"github.com/Ashutosh258/SnapCage/internal/session"
	"github.com/Ashutosh258/SnapCage/internal/snapshot"
	"github.com/Ashutosh258/SnapCage/internal/testutil"
)

// harness is an MCP server wired to a real sandboxd HTTP handler backed by
// the deterministic SQL runner, all in-process.
type harness struct {
	t     *testing.T
	srv   *mcp.Server
	store *snapshot.Store
	url   string // sandboxd base URL
	id    int
}

func newHarness(t *testing.T, maxExecs int) *harness {
	t.Helper()
	store, err := snapshot.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mgr := session.NewManager(store, &testutil.SQLRunner{}, session.DefaultConfig())
	sandboxd := httptest.NewServer(api.New(mgr, nil, nil))
	t.Cleanup(func() { sandboxd.Close(); store.Close() })
	return &harness{t: t, store: store, url: sandboxd.URL, srv: mcp.NewServer(mcp.Config{APIURL: sandboxd.URL, MaxExecsPerSession: maxExecs})}
}

type rpcResp struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (h *harness) rpc(method string, params any) rpcResp {
	h.t.Helper()
	h.id++
	msg, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": h.id, "method": method, "params": params})
	raw := h.srv.HandleMessage(context.Background(), msg)
	var r rpcResp
	if err := json.Unmarshal(raw, &r); err != nil {
		h.t.Fatalf("bad response %s: %v", raw, err)
	}
	if string(r.ID) != fmt.Sprint(h.id) {
		h.t.Fatalf("response id %s, want %d", r.ID, h.id)
	}
	return r
}

type toolOut struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	Structured map[string]any `json:"structuredContent"`
	IsError    bool           `json:"isError"`
}

func (h *harness) call(tool string, args map[string]any) toolOut {
	h.t.Helper()
	r := h.rpc("tools/call", map[string]any{"name": tool, "arguments": args})
	if r.Error != nil {
		h.t.Fatalf("%s: rpc error %+v", tool, r.Error)
	}
	var out toolOut
	if err := json.Unmarshal(r.Result, &out); err != nil {
		h.t.Fatal(err)
	}
	if len(out.Content) != 1 || out.Content[0].Type != "text" || out.Content[0].Text == "" {
		h.t.Fatalf("%s: malformed content %+v", tool, out.Content)
	}
	return out
}

func (h *harness) mustOK(tool string, args map[string]any) map[string]any {
	h.t.Helper()
	out := h.call(tool, args)
	if out.IsError {
		h.t.Fatalf("%s returned error: %s", tool, out.Content[0].Text)
	}
	return out.Structured
}

func (h *harness) count(sid, query string) int {
	h.t.Helper()
	db, err := h.store.QueryState(sid)
	if err != nil {
		h.t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(query).Scan(&n); err != nil {
		return -1
	}
	return n
}

func (h *harness) execCount(sid string) int {
	h.t.Helper()
	n := 0
	for _, e := range h.mustOK("get_audit_log", map[string]any{"session_id": sid})["entries"].([]any) {
		if e.(map[string]any)["action"] == "exec" {
			n++
		}
	}
	return n
}

// ------------------------------------------------------------------ tests

func TestInitializeAndToolDiscovery(t *testing.T) {
	h := newHarness(t, 5)

	init := h.rpc("initialize", map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "test"}})
	var ir struct {
		ProtocolVersion string         `json:"protocolVersion"`
		Capabilities    map[string]any `json:"capabilities"`
		ServerInfo      struct{ Name string }
	}
	json.Unmarshal(init.Result, &ir)
	if ir.ProtocolVersion != "2025-03-26" || ir.Capabilities["tools"] == nil || ir.ServerInfo.Name != "snapcage-mcp" {
		t.Fatalf("initialize: %s", init.Result)
	}

	r := h.rpc("tools/list", nil)
	var list struct {
		Tools []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
			InputSchema struct {
				Type                 string                     `json:"type"`
				Properties           map[string]json.RawMessage `json:"properties"`
				Required             []string                   `json:"required"`
				AdditionalProperties *bool                      `json:"additionalProperties"`
			} `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(r.Result, &list); err != nil {
		t.Fatal(err)
	}
	wantRequired := map[string][]string{
		"create_session":   nil,
		"exec_in_sandbox":  {"session_id", "cmd"},
		"rollback_session": {"session_id", "snapshot_id"},
		"get_audit_log":    {"session_id"},
	}
	if len(list.Tools) != len(wantRequired) {
		t.Fatalf("got %d tools", len(list.Tools))
	}
	for _, tool := range list.Tools {
		want, ok := wantRequired[tool.Name]
		if !ok {
			t.Fatalf("unexpected tool %s", tool.Name)
		}
		s := tool.InputSchema
		if s.Type != "object" || s.AdditionalProperties == nil || *s.AdditionalProperties || tool.Description == "" {
			t.Errorf("%s: schema not strict: %+v", tool.Name, s)
		}
		if fmt.Sprint(s.Required) != fmt.Sprint(want) {
			t.Errorf("%s: required=%v want %v", tool.Name, s.Required, want)
		}
		for _, req := range want {
			if _, ok := s.Properties[req]; !ok {
				t.Errorf("%s: required %q missing from properties", tool.Name, req)
			}
		}
	}
	var execProps map[string]json.RawMessage
	for _, tool := range list.Tools {
		if tool.Name == "exec_in_sandbox" {
			execProps = tool.InputSchema.Properties
		}
	}
	for _, p := range []string{"timeout_sec", "memory_mb", "confirm_destructive"} {
		if _, ok := execProps[p]; !ok {
			t.Errorf("exec_in_sandbox missing property %s", p)
		}
	}
}

func TestHappyPathExecAndRollback(t *testing.T) {
	h := newHarness(t, 20)
	created := h.mustOK("create_session", map[string]any{
		"init_sql": "CREATE TABLE t(x INTEGER); INSERT INTO t VALUES (1),(2),(3);",
	})
	sid := created["session_id"].(string)

	ex := h.mustOK("exec_in_sandbox", map[string]any{
		"session_id": sid, "cmd": []string{"sql", "DELETE FROM t WHERE x >= 2"}, "timeout_sec": 5, "memory_mb": 64,
	})
	if ex["status"] != "ok" {
		t.Fatalf("exec: %+v", ex)
	}
	if budget := ex["budget"].(map[string]any); budget["used"] != 1.0 || budget["remaining"] != 19.0 {
		t.Fatalf("budget: %+v", budget)
	}
	if n := h.count(sid, "SELECT count(*) FROM t"); n != 1 {
		t.Fatalf("after delete: %d rows", n)
	}

	rb := h.mustOK("rollback_session", map[string]any{"session_id": sid, "snapshot_id": ex["snapshot_id"]})
	if rb["restored_snapshot_id"] != ex["snapshot_id"] || rb["safety_snapshot_id"] == "" {
		t.Fatalf("rollback: %+v", rb)
	}
	if n := h.count(sid, "SELECT count(*) FROM t"); n != 3 {
		t.Fatalf("after rollback: %d rows", n)
	}

	var actions []string
	for _, e := range h.mustOK("get_audit_log", map[string]any{"session_id": sid})["entries"].([]any) {
		actions = append(actions, e.(map[string]any)["action"].(string))
	}
	if strings.Join(actions, ",") != "session_create,exec,rollback" {
		t.Fatalf("audit: %v", actions)
	}
}

func TestBudgetExhaustionRefuses(t *testing.T) {
	h := newHarness(t, 2)
	sid := h.mustOK("create_session", map[string]any{"init_sql": "CREATE TABLE t(x)"})["session_id"].(string)

	for i := range 2 {
		h.mustOK("exec_in_sandbox", map[string]any{"session_id": sid, "cmd": []string{"sql", fmt.Sprintf("INSERT INTO t VALUES (%d)", i)}})
	}
	out := h.call("exec_in_sandbox", map[string]any{"session_id": sid, "cmd": []string{"sql", "INSERT INTO t VALUES (99)"}})
	if !out.IsError || out.Structured["refused"] != true || out.Structured["reason"] != "budget_exhausted" {
		t.Fatalf("expected budget refusal, got %+v", out.Structured)
	}
	if out.Structured["execs_used"] != 2.0 || out.Structured["max_execs"] != 2.0 {
		t.Fatalf("refusal counts: %+v", out.Structured)
	}
	// The refused command never reached sandboxd.
	if n := h.execCount(sid); n != 2 {
		t.Fatalf("sandboxd ran %d execs, want 2", n)
	}
	if n := h.count(sid, "SELECT count(*) FROM t"); n != 2 {
		t.Fatalf("rows = %d", n)
	}

	// Budgets are per session: a new session starts fresh.
	sid2 := h.mustOK("create_session", map[string]any{})["session_id"].(string)
	h.mustOK("exec_in_sandbox", map[string]any{"session_id": sid2, "cmd": []string{"sql", "SELECT 1"}})
}

func TestBudgetSurvivesServerRestart(t *testing.T) {
	h := newHarness(t, 1)
	sid := h.mustOK("create_session", map[string]any{})["session_id"].(string)
	h.mustOK("exec_in_sandbox", map[string]any{"session_id": sid, "cmd": []string{"sql", "SELECT 1"}})

	// A brand-new MCP server pointed at the same sandboxd still refuses,
	// because the budget is derived from the audit log, not process memory.
	h2 := &harness{t: t, store: h.store, srv: mcp.NewServer(mcp.Config{APIURL: h.url, MaxExecsPerSession: 1})}
	out := h2.call("exec_in_sandbox", map[string]any{"session_id": sid, "cmd": []string{"sql", "SELECT 1"}})
	if out.Structured["reason"] != "budget_exhausted" {
		t.Fatalf("restart reset the budget: %+v", out.Structured)
	}
}

func TestDestructiveCommandRequiresConfirmation(t *testing.T) {
	h := newHarness(t, 20)
	sid := h.mustOK("create_session", map[string]any{
		"init_sql": "CREATE TABLE users(id INTEGER); INSERT INTO users VALUES (1),(2);",
	})["session_id"].(string)

	drop := []string{"sql", "DROP TABLE users"}
	out := h.call("exec_in_sandbox", map[string]any{"session_id": sid, "cmd": drop})
	if !out.IsError || out.Structured["refused"] != true || out.Structured["reason"] != "confirmation_required" {
		t.Fatalf("expected confirmation refusal, got %+v", out.Structured)
	}
	matches := out.Structured["matches"].([]any)
	if matches[0].(map[string]any)["rule"] != "sql_drop" {
		t.Fatalf("matches: %+v", matches)
	}
	if !strings.Contains(out.Content[0].Text, "confirm_destructive") {
		t.Fatalf("refusal text does not explain how to proceed: %s", out.Content[0].Text)
	}
	// Nothing ran: no exec in the audit log, table intact.
	if h.execCount(sid) != 0 || h.count(sid, "SELECT count(*) FROM users") != 2 {
		t.Fatal("refused command was executed")
	}

	// Explicit confirmation lets it through.
	ex := h.mustOK("exec_in_sandbox", map[string]any{"session_id": sid, "cmd": drop, "confirm_destructive": true})
	if ex["status"] != "ok" || h.count(sid, "SELECT count(*) FROM users") != -1 {
		t.Fatalf("confirmed drop did not run: %+v", ex)
	}
	// ... and is still undoable.
	h.mustOK("rollback_session", map[string]any{"session_id": sid, "snapshot_id": ex["snapshot_id"]})
	if h.count(sid, "SELECT count(*) FROM users") != 2 {
		t.Fatal("rollback after confirmed drop failed")
	}
}

func TestArgumentValidation(t *testing.T) {
	h := newHarness(t, 20)
	sid := h.mustOK("create_session", map[string]any{})["session_id"].(string)

	bad := []map[string]any{
		{"cmd": []string{"sql", "SELECT 1"}},                                 // missing session_id
		{"session_id": "../../etc", "cmd": []string{"ls"}},                   // bad pattern
		{"session_id": sid},                                                  // missing cmd
		{"session_id": sid, "cmd": []string{}},                               // empty cmd
		{"session_id": sid, "cmd": "ls"},                                     // wrong type
		{"session_id": sid, "cmd": []string{"ls"}, "timeout_sec": 0},         // below min
		{"session_id": sid, "cmd": []string{"ls"}, "timeout_sec": 121},       // above max
		{"session_id": sid, "cmd": []string{"ls"}, "timeout_sec": 1.5},       // not integer
		{"session_id": sid, "cmd": []string{"ls"}, "memory_mb": 4096},        // above max
		{"session_id": sid, "cmd": []string{"ls"}, "privileged": true},       // unknown field
		{"session_id": sid, "cmd": []string{"ls"}, "confirm_destructive": 1}, // wrong type
	}
	for _, args := range bad {
		if out := h.call("exec_in_sandbox", args); !out.IsError || !strings.Contains(out.Content[0].Text, "invalid arguments") {
			t.Errorf("%v: want invalid-arguments error, got %s", args, out.Content[0].Text)
		}
	}
	if h.execCount(sid) != 0 {
		t.Fatal("invalid call reached sandboxd")
	}
	if out := h.call("rollback_session", map[string]any{"session_id": sid, "snapshot_id": "nope"}); !out.IsError {
		t.Error("bad snapshot_id accepted")
	}
	// A well-formed but unknown session surfaces sandboxd's 404.
	out := h.call("get_audit_log", map[string]any{"session_id": "ses_000000000000000000000000"})
	if !out.IsError || out.Structured["http_status"] != 404.0 {
		t.Errorf("unknown session: %+v", out.Structured)
	}
}

func TestProtocolErrors(t *testing.T) {
	h := newHarness(t, 20)
	ctx := context.Background()

	if r := h.rpc("no/such/method", nil); r.Error == nil || r.Error.Code != -32601 {
		t.Errorf("unknown method: %+v", r.Error)
	}
	if r := h.rpc("tools/call", map[string]any{"name": "format_disk"}); r.Error == nil || r.Error.Code != -32602 {
		t.Errorf("unknown tool: %+v", r.Error)
	}
	var r rpcResp
	json.Unmarshal(h.srv.HandleMessage(ctx, []byte(`{not json`)), &r)
	if r.Error == nil || r.Error.Code != -32700 || string(r.ID) != "null" {
		t.Errorf("parse error: %+v id=%s", r.Error, r.ID)
	}
	json.Unmarshal(h.srv.HandleMessage(ctx, []byte(`[{"jsonrpc":"2.0","id":1,"method":"ping"}]`)), &r)
	if r.Error == nil || r.Error.Code != -32600 {
		t.Errorf("batch: %+v", r.Error)
	}
	if out := h.srv.HandleMessage(ctx, []byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)); out != nil {
		t.Errorf("notification got a response: %s", out)
	}
	if out := h.srv.HandleMessage(ctx, []byte(`{"jsonrpc":"2.0","method":"tools/list"}`)); out != nil {
		t.Errorf("request without id treated as call: %s", out)
	}
	if r := h.rpc("ping", nil); r.Error != nil || string(r.Result) != "{}" {
		t.Errorf("ping: %s %+v", r.Result, r.Error)
	}
}

func TestServeOverStdioFraming(t *testing.T) {
	h := newHarness(t, 20)
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		``,
		`{"jsonrpc":"2.0","id":"two","method":"tools/list"}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	if err := h.srv.Serve(context.Background(), strings.NewReader(in), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("want 2 response lines, got %d: %q", len(lines), out.String())
	}
	if !strings.Contains(lines[0], `"id":1`) || !strings.Contains(lines[1], `"id":"two"`) || !strings.Contains(lines[1], "exec_in_sandbox") {
		t.Fatalf("unexpected output: %q", lines)
	}
}
