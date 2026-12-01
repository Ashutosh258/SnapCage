// Package metrics defines SnapCage's Prometheus instruments.
//
// Every instance owns its own registry (no global state), so tests can create
// as many as they like and assert on exact values. All methods are nil-safe:
// a nil *Metrics turns instrumentation into a no-op.
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Exec status label values.
const (
	StatusOK      = "ok"
	StatusTimeout = "timeout"
	StatusOOM     = "oom"
	StatusNonzero = "nonzero"
	StatusError   = "error" // the control plane failed to run the sandbox
)

var execStatuses = []string{StatusOK, StatusTimeout, StatusOOM, StatusNonzero, StatusError}

type Metrics struct {
	Registry *prometheus.Registry

	ExecDuration   *prometheus.HistogramVec
	ExecTotal      *prometheus.CounterVec
	Rollbacks      prometheus.Counter
	SnapshotSize   prometheus.Histogram
	ActiveSessions prometheus.Gauge
	HTTPRequests   *prometheus.CounterVec
}

// New builds the instruments and registers them, plus Go runtime and process
// collectors, on a fresh registry.
func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		ExecDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "snapcage_exec_duration_seconds",
			Help:    "Wall-clock duration of sandboxed commands, by outcome.",
			Buckets: prometheus.ExponentialBucketsRange(0.05, 120, 12),
		}, []string{"status"}),
		ExecTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "snapcage_exec_total",
			Help: "Sandboxed commands executed, by outcome.",
		}, []string{"status"}),
		Rollbacks: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "snapcage_rollbacks_total",
			Help: "Successful session rollbacks.",
		}),
		SnapshotSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "snapcage_snapshot_size_bytes",
			Help:    "Size of each snapshot written.",
			Buckets: prometheus.ExponentialBuckets(4<<10, 4, 10), // 4 KiB .. 1 GiB
		}),
		ActiveSessions: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "snapcage_active_sessions",
			Help: "Sessions created and not yet deleted.",
		}),
		HTTPRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "snapcage_http_requests_total",
			Help: "HTTP requests served, by route pattern and status code.",
		}, []string{"route", "code"}),
	}
	m.Registry.MustRegister(
		m.ExecDuration, m.ExecTotal, m.Rollbacks, m.SnapshotSize, m.ActiveSessions, m.HTTPRequests,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	// Pre-create every status series so dashboards see 0 instead of "no data".
	for _, s := range execStatuses {
		m.ExecTotal.WithLabelValues(s)
		m.ExecDuration.WithLabelValues(s)
	}
	return m
}

// Handler serves the registry in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{Registry: m.Registry})
}

func (m *Metrics) ObserveExec(status string, d time.Duration) {
	if m == nil {
		return
	}
	m.ExecTotal.WithLabelValues(status).Inc()
	m.ExecDuration.WithLabelValues(status).Observe(d.Seconds())
}

func (m *Metrics) ObserveSnapshot(sizeBytes int64) {
	if m == nil {
		return
	}
	m.SnapshotSize.Observe(float64(sizeBytes))
}

func (m *Metrics) IncRollbacks() {
	if m != nil {
		m.Rollbacks.Inc()
	}
}

func (m *Metrics) SetActiveSessions(n int) {
	if m != nil {
		m.ActiveSessions.Set(float64(n))
	}
}

func (m *Metrics) AddActiveSessions(delta float64) {
	if m != nil {
		m.ActiveSessions.Add(delta)
	}
}

func (m *Metrics) ObserveHTTP(route, code string) {
	if m != nil {
		m.HTTPRequests.WithLabelValues(route, code).Inc()
	}
}
