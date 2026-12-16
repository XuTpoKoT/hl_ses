package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/example/hl-ses/internal/analytics"
	"github.com/example/hl-ses/internal/cache"
	"github.com/example/hl-ses/internal/metrics"
)

// Server wires HTTP handlers to the analytics engine, Redis cache and metrics.
type Server struct {
	engine  *analytics.Engine
	cache   *cache.Store
	metrics *metrics.Metrics
	logger  *slog.Logger
	mux     *http.ServeMux
}

// New builds the HTTP server and registers all routes.
func New(engine *analytics.Engine, store *cache.Store, m *metrics.Metrics, logger *slog.Logger) *Server {
	s := &Server{
		engine:  engine,
		cache:   store,
		metrics: m,
		logger:  logger,
		mux:     http.NewServeMux(),
	}
	s.mux.Handle("POST /api/v1/events", s.instrument("ingest", http.HandlerFunc(s.handleIngest)))
	s.mux.Handle("GET /api/v1/predict", s.instrument("predict", http.HandlerFunc(s.handlePredict)))
	s.mux.Handle("GET /api/v1/devices/{id}", s.instrument("device_stats", http.HandlerFunc(s.handleDeviceStats)))
	s.mux.Handle("GET /api/v1/stats", s.instrument("stats", http.HandlerFunc(s.handleStats)))
	s.mux.Handle("GET /healthz", s.instrument("healthz", http.HandlerFunc(s.handleHealthz)))
	s.mux.Handle("GET /readyz", s.instrument("readyz", http.HandlerFunc(s.handleReadyz)))
	s.mux.Handle("GET /metrics", s.instrument("metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})))
	return s
}

// Handler returns the root HTTP handler (with recovery middleware).
func (s *Server) Handler() http.Handler {
	return s.recoverer(s.mux)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// instrument records request counters, latency histogram and RPS window.
func (s *Server) instrument(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		duration := time.Since(start).Seconds()
		status := strconv.Itoa(rec.status)
		s.metrics.RequestsTotal.WithLabelValues(r.Method, route, status).Inc()
		s.metrics.RequestDuration.WithLabelValues(r.Method, route).Observe(duration)
		s.metrics.IncRequest()
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("panic recovered", "panic", rec, "path", r.URL.Path)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	defer r.Body.Close()

	var ev analytics.Event
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&ev); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body: " + err.Error()})
		return
	}
	if ev.DeviceID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "device_id is required"})
		return
	}
	if len(ev.DeviceID) > 128 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "device_id is too long"})
		return
	}
	if math.IsNaN(ev.Value) || math.IsInf(ev.Value, 0) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "value must be a finite number"})
		return
	}
	if ev.Timestamp == 0 {
		ev.Timestamp = time.Now().UnixMilli()
	}

	res, err := s.engine.Ingest(r.Context(), ev)
	if err != nil {
		if errors.Is(err, r.Context().Err()) {
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}

	s.metrics.EventsTotal.Inc()
	s.metrics.EventsSummary.Observe(res.ZScore)
	s.metrics.IncEvent()
	if res.Anomaly {
		s.metrics.AnomaliesTotal.Inc()
	}
	if res.HasForecast {
		s.metrics.PredictionsTotal.Inc()
		if !res.Accurate {
			s.metrics.PredictionErrorsTotal.Inc()
		}
	}
	s.updateGauges()

	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "result": res})
}

func (s *Server) handlePredict(w http.ResponseWriter, r *http.Request) {
	deviceID := r.URL.Query().Get("device_id")
	if deviceID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "device_id query parameter is required"})
		return
	}

	var (
		pred analytics.Prediction
		hit  bool
	)
	if r.URL.Query().Get("nocache") != "1" {
		if cached, ok := s.cache.GetPrediction(r.Context(), deviceID); ok {
			pred = cached
			hit = true
			s.metrics.CacheRequests.WithLabelValues("hit").Inc()
		}
	}
	if !hit {
		s.metrics.CacheRequests.WithLabelValues("miss").Inc()
		s.cache.RecordMiss()
		// Cache-miss path: recompute the rolling average from the raw
		// sliding window stored in Redis (or from the engine if Redis is
		// unavailable), then populate the aggregate cache.
		var ok bool
		pred, ok = s.cache.RecomputePrediction(r.Context(), deviceID, s.engine.Config().WindowSize)
		if !ok {
			var err error
			pred, err = s.engine.Predict(r.Context(), deviceID)
			if err != nil {
				if errors.Is(err, r.Context().Err()) {
					return
				}
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
				return
			}
		}
		_ = s.cache.SetPrediction(r.Context(), pred)
	}

	source := "miss"
	if hit {
		source = "hit"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"cache":      source,
		"prediction": pred,
	})
}

func (s *Server) handleDeviceStats(w http.ResponseWriter, r *http.Request) {
	deviceID := r.PathValue("id")
	if deviceID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "device id is required"})
		return
	}
	st, err := s.engine.DeviceStats(r.Context(), deviceID)
	if err != nil {
		if errors.Is(err, r.Context().Err()) {
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	events, anomalies, predicted, accurate := s.engine.Totals()
	hits, misses := s.cache.Stats()
	resp := map[string]any{
		"events":              events,
		"anomalies":           anomalies,
		"anomaly_rate":        ratio(anomalies, events),
		"predictions":         predicted,
		"accurate":            accurate,
		"prediction_accuracy": ratio(accurate, predicted),
		"active_devices":      s.engine.ActiveDevices(),
		"cache_hits":          hits,
		"cache_misses":        misses,
		"window_size":         s.engine.Config().WindowSize,
		"z_threshold":         s.engine.Config().ZThreshold,
		"accuracy_tolerance":  s.engine.Config().AccuracyTolerance,
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	redisOK := s.cache.Ping(ctx) == nil
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "redis": redisOK})
}

func (s *Server) updateGauges() {
	events, anomalies, predicted, accurate := s.engine.Totals()
	s.metrics.AnomalyRate.Set(ratio(anomalies, events))
	s.metrics.PredictionAccuracy.Set(ratio(accurate, predicted))
	s.metrics.ActiveDevices.Set(float64(s.engine.ActiveDevices()))
}

func ratio(num, den uint64) float64 {
	if den == 0 {
		return 0
	}
	return float64(num) / float64(den)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}
