// Package api exposes the session manager over a small JSON/HTTP interface
// using only the Go 1.22+ standard-library router.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/Ashutosh258/SnapCage/internal/metrics"
	"github.com/Ashutosh258/SnapCage/internal/session"
)

const maxBodyBytes = 1 << 20

// Handler wires routes to a session.Manager.
type Handler struct {
	mgr     *session.Manager
	log     *slog.Logger
	metrics *metrics.Metrics
}

// New returns an http.Handler with all /v1 routes registered. log and mt may
// be nil; with a non-nil mt, GET /metrics serves Prometheus metrics.
func New(mgr *session.Manager, log *slog.Logger, mt *metrics.Metrics) http.Handler {
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	h := &Handler{mgr: mgr, log: log, metrics: mt}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	if mt != nil {
		mux.Handle("GET /metrics", mt.Handler())
	}
	mux.HandleFunc("POST /v1/sessions", h.createSession)
	mux.HandleFunc("DELETE /v1/sessions/{id}", h.deleteSession)
	mux.HandleFunc("POST /v1/sessions/{id}/exec", h.exec)
	mux.HandleFunc("POST /v1/sessions/{id}/rollback/{snapshot_id}", h.rollback)
	mux.HandleFunc("GET /v1/sessions/{id}/audit", h.audit)
	mux.HandleFunc("GET /v1/sessions/{id}/snapshots", h.snapshots)
	return h.logRequests(mux)
}

func (h *Handler) deleteSession(w http.ResponseWriter, r *http.Request) {
	res, err := h.mgr.DeleteSession(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *Handler) createSession(w http.ResponseWriter, r *http.Request) {
	var req session.CreateRequest
	if err := decodeOptional(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	res, err := h.mgr.CreateSession(r.Context(), req)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (h *Handler) exec(w http.ResponseWriter, r *http.Request) {
	var req session.ExecRequest
	if err := decode(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	res, err := h.mgr.Exec(r.Context(), r.PathValue("id"), req)
	if err != nil {
		h.fail(w, err)
		return
	}
	// The command's own failure (non-zero exit, timeout, OOM) is a successful
	// API call; it is reported in the body's status field.
	writeJSON(w, http.StatusOK, res)
}

func (h *Handler) rollback(w http.ResponseWriter, r *http.Request) {
	res, err := h.mgr.Rollback(r.Context(), r.PathValue("id"), r.PathValue("snapshot_id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *Handler) audit(w http.ResponseWriter, r *http.Request) {
	entries, err := h.mgr.Audit(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"session_id": r.PathValue("id"), "entries": entries})
}

func (h *Handler) snapshots(w http.ResponseWriter, r *http.Request) {
	snaps, err := h.mgr.Snapshots(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"session_id": r.PathValue("id"), "snapshots": snaps})
}

func (h *Handler) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, session.ErrNotFound):
		writeError(w, http.StatusNotFound, err)
	case session.IsInputError(err):
		writeError(w, http.StatusBadRequest, err)
	default:
		h.log.Error("request failed", "err", err)
		writeError(w, http.StatusInternalServerError, err)
	}
}

func (h *Handler) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(sw, r)
		// ServeMux records the matched pattern on r; using it (not the raw
		// path) keeps the metric's label cardinality bounded.
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		h.metrics.ObserveHTTP(route, strconv.Itoa(sw.status))
		h.log.Info("http", "method", r.Method, "path", r.URL.Path, "status", sw.status, "ms", time.Since(start).Milliseconds())
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}

// decodeOptional accepts an empty body as the zero value.
func decodeOptional(r *http.Request, v any) error {
	if err := decode(r, v); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
