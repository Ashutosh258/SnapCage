package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Ashutosh258/SnapCage/internal/session"
	"github.com/Ashutosh258/SnapCage/internal/snapshot"
)

// APIError is a non-2xx answer from sandboxd.
type APIError struct {
	Status  int    `json:"http_status"`
	Message string `json:"error"`
}

func (e *APIError) Error() string { return fmt.Sprintf("sandboxd %d: %s", e.Status, e.Message) }

// Client is a typed HTTP client for sandboxd's /v1 API.
type Client struct {
	base string
	http *http.Client
}

// NewClient targets baseURL (e.g. http://localhost:8080). hc may be nil.
func NewClient(baseURL string, hc *http.Client) *Client {
	if hc == nil {
		// Longer than sandboxd's max exec timeout (120s) plus snapshot time.
		hc = &http.Client{Timeout: 150 * time.Second}
	}
	return &Client{base: strings.TrimRight(baseURL, "/"), http: hc}
}

func (c *Client) CreateSession(ctx context.Context, initSQL string) (session.CreateResult, error) {
	var out session.CreateResult
	err := c.do(ctx, http.MethodPost, "/v1/sessions", session.CreateRequest{InitSQL: initSQL}, &out)
	return out, err
}

func (c *Client) Exec(ctx context.Context, sessionID string, req session.ExecRequest) (session.ExecResult, error) {
	var out session.ExecResult
	err := c.do(ctx, http.MethodPost, "/v1/sessions/"+url.PathEscape(sessionID)+"/exec", req, &out)
	return out, err
}

func (c *Client) Rollback(ctx context.Context, sessionID, snapshotID string) (session.RollbackResult, error) {
	var out session.RollbackResult
	err := c.do(ctx, http.MethodPost,
		"/v1/sessions/"+url.PathEscape(sessionID)+"/rollback/"+url.PathEscape(snapshotID), nil, &out)
	return out, err
}

func (c *Client) Audit(ctx context.Context, sessionID string) ([]snapshot.AuditEntry, error) {
	var out struct {
		Entries []snapshot.AuditEntry `json:"entries"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/sessions/"+url.PathEscape(sessionID)+"/audit", nil, &out)
	return out.Entries, err
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("sandboxd unreachable: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		apiErr := &APIError{Status: resp.StatusCode}
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &e) == nil && e.Error != "" {
			apiErr.Message = e.Error
		} else {
			apiErr.Message = strings.TrimSpace(string(raw))
		}
		return apiErr
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}
