package server

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/example/hl-ses/internal/analytics"
	"github.com/example/hl-ses/internal/metrics"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestServer(t *testing.T) (*Server, *analytics.Engine) {
	t.Helper()
	engine := analytics.NewEngine(analytics.DefaultConfig(), 2)
	engine.Start()
	t.Cleanup(engine.Stop)
	m := metrics.New("test")
	srv := New(engine, nil, m, testLogger())
	return srv, engine
}

func TestIngestPredictAndStats(t *testing.T) {
	srv, _ := newTestServer(t)
	h := srv.Handler()

	for i := 0; i < 25; i++ {
		body, _ := json.Marshal(analytics.Event{DeviceID: "sensor-1", Value: 100 + float64(i%3)})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("ingest status = %d, body = %s", rec.Code, rec.Body.String())
		}
	}

	// Cache is nil in this test, so predict goes through the engine (miss).
	req := httptest.NewRequest(http.MethodGet, "/api/v1/predict?device_id=sensor-1", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("predict status = %d", rec.Code)
	}
	var predResp struct {
		Cache      string               `json:"cache"`
		Prediction analytics.Prediction `json:"prediction"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &predResp); err != nil {
		t.Fatalf("decode predict: %v", err)
	}
	if predResp.Cache != "miss" {
		t.Fatalf("cache = %q, want miss", predResp.Cache)
	}
	if predResp.Prediction.Events != 25 {
		t.Fatalf("prediction events = %d, want 25", predResp.Prediction.Events)
	}
	if predResp.Prediction.NextForecast < 100 || predResp.Prediction.NextForecast > 102 {
		t.Fatalf("unexpected next forecast %v", predResp.Prediction.NextForecast)
	}

	// Stats endpoint.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("stats status = %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"events":25`) {
		t.Fatalf("stats body does not contain events counter: %s", rec.Body.String())
	}

	// Metrics endpoint exposes Prometheus counters.
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	for _, want := range []string{"hl_events_total 25", "hl_requests_total", "hl_request_duration_seconds_bucket"} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("metrics missing %q", want)
		}
	}
}

func TestIngestValidation(t *testing.T) {
	srv, _ := newTestServer(t)
	h := srv.Handler()

	cases := []string{
		`{"value": 10}`,
		`{"device_id": "", "value": 10}`,
		`not-json`,
	}
	for _, body := range cases {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/events", strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("body %q: status = %d, want 400", body, rec.Code)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/predict", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("predict without device_id: status = %d, want 400", rec.Code)
	}
}
