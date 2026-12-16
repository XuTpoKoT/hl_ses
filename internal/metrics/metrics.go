package metrics

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics owns the Prometheus registry and all exported service metrics.
type Metrics struct {
	Registry *prometheus.Registry

	RequestsTotal         *prometheus.CounterVec
	RequestDuration       *prometheus.HistogramVec
	EventsTotal           prometheus.Counter
	AnomaliesTotal        prometheus.Counter
	PredictionsTotal      prometheus.Counter
	PredictionErrorsTotal prometheus.Counter
	CacheRequests         *prometheus.CounterVec

	RPS                prometheus.Gauge
	EventsRPS          prometheus.Gauge
	AnomalyRate        prometheus.Gauge
	PredictionAccuracy prometheus.Gauge
	ActiveDevices      prometheus.Gauge
	AnalyticsWindow    prometheus.Gauge
	EventsSummary      prometheus.Summary

	reqWindow atomic.Uint64
	evtWindow atomic.Uint64
}

// New builds and registers all metrics in a dedicated registry.
func New(version string) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		Registry: reg,
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "hl",
			Name:      "requests_total",
			Help:      "Total HTTP requests processed, by method, route and status.",
		}, []string{"method", "route", "status"}),
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "hl",
			Name:      "request_duration_seconds",
			Help:      "HTTP request latency in seconds.",
			Buckets:   []float64{0.001, 0.0025, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
		}, []string{"method", "route"}),
		EventsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "hl",
			Name:      "events_total",
			Help:      "Total stream events ingested.",
		}),
		AnomaliesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "hl",
			Name:      "anomalies_total",
			Help:      "Total anomalies detected with z-score above threshold.",
		}),
		PredictionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "hl",
			Name:      "predictions_total",
			Help:      "Total rolling-average predictions evaluated against actual values.",
		}),
		PredictionErrorsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "hl",
			Name:      "prediction_errors_total",
			Help:      "Total predictions whose relative error exceeded the accuracy tolerance.",
		}),
		CacheRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "hl",
			Name:      "cache_requests_total",
			Help:      "Prediction cache lookups by result (hit/miss).",
		}, []string{"result"}),
		RPS: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "hl",
			Name:      "rps",
			Help:      "Current HTTP requests per second (1s window).",
		}),
		EventsRPS: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "hl",
			Name:      "events_rps",
			Help:      "Current ingested events per second (1s window).",
		}),
		AnomalyRate: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "hl",
			Name:      "anomaly_rate",
			Help:      "Cumulative share of ingested events flagged as anomalies.",
		}),
		PredictionAccuracy: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "hl",
			Name:      "prediction_accuracy",
			Help:      "Cumulative share of predictions within the error tolerance.",
		}),
		ActiveDevices: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "hl",
			Name:      "active_devices",
			Help:      "Number of devices currently tracked by the analytics engine.",
		}),
		AnalyticsWindow: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "hl",
			Name:      "analytics_window_size",
			Help:      "Sliding window size in events.",
		}),
		EventsSummary: prometheus.NewSummary(prometheus.SummaryOpts{
			Namespace:  "hl",
			Name:       "anomaly_zscore",
			Help:       "Observed z-scores of ingested events.",
			Objectives: map[float64]float64{0.5: 0.05, 0.9: 0.01, 0.99: 0.001},
		}),
	}

	m.AnalyticsWindow.Set(50)
	reg.MustRegister(
		m.RequestsTotal,
		m.RequestDuration,
		m.EventsTotal,
		m.AnomaliesTotal,
		m.PredictionsTotal,
		m.PredictionErrorsTotal,
		m.CacheRequests,
		m.RPS,
		m.EventsRPS,
		m.AnomalyRate,
		m.PredictionAccuracy,
		m.ActiveDevices,
		m.AnalyticsWindow,
		m.EventsSummary,
	)
	m.CacheRequests.WithLabelValues("hit").Add(0)
	m.CacheRequests.WithLabelValues("miss").Add(0)
	return m
}

// IncRequest increments the 1-second window counters used for RPS gauges.
func (m *Metrics) IncRequest() { m.reqWindow.Add(1) }

// IncEvent increments the event counter for the events RPS gauge.
func (m *Metrics) IncEvent() { m.evtWindow.Add(1) }

// StartRPSCounter updates hl_rps and hl_events_rps every second until ctx
// is cancelled. It runs in its own goroutine.
func (m *Metrics) StartRPSCounter(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.RPS.Set(float64(m.reqWindow.Swap(0)))
				m.EventsRPS.Set(float64(m.evtWindow.Swap(0)))
			}
		}
	}()
}
