package analytics

import (
	"math"
	"time"
)

// Config controls the statistical analytics pipeline.
type Config struct {
	// WindowSize is the sliding window length (default 50 events).
	WindowSize int
	// ZThreshold is the anomaly threshold for |z-score| (default 2.0).
	ZThreshold float64
	// MinSamples is the minimum number of events in the window before
	// z-score anomalies and predictions are evaluated (default 20).
	MinSamples int
	// AccuracyTolerance is the relative error below which a prediction is
	// considered accurate (default 0.10 = 10%).
	AccuracyTolerance float64
}

// DefaultConfig returns the project defaults (window=50, z=2.0).
func DefaultConfig() Config {
	return Config{
		WindowSize:        50,
		ZThreshold:        2.0,
		MinSamples:        20,
		AccuracyTolerance: 0.10,
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.WindowSize <= 0 {
		c.WindowSize = d.WindowSize
	}
	if c.ZThreshold <= 0 {
		c.ZThreshold = d.ZThreshold
	}
	if c.MinSamples <= 0 {
		c.MinSamples = d.MinSamples
	}
	if c.MinSamples > c.WindowSize {
		c.MinSamples = c.WindowSize
	}
	if c.AccuracyTolerance <= 0 {
		c.AccuracyTolerance = d.AccuracyTolerance
	}
	return c
}

// Event is a single measurement coming from an IoT device (or API client).
type Event struct {
	DeviceID  string  `json:"device_id"`
	Value     float64 `json:"value"`
	Timestamp int64   `json:"ts,omitempty"`
}

// Result is the output of the analytics pipeline for one event.
type Result struct {
	DeviceID string  `json:"device_id"`
	Value    float64 `json:"value"`

	// Forecast is the rolling average of the window BEFORE this event,
	// i.e. the prediction that was made for the current value.
	Forecast    float64 `json:"forecast"`
	HasForecast bool    `json:"has_forecast"`
	WindowSize  int     `json:"window_size"`

	// NextForecast is the rolling average AFTER adding this event and is
	// the prediction for the next event.
	NextForecast float64 `json:"next_forecast"`

	ZScore  float64 `json:"zscore"`
	Anomaly bool    `json:"anomaly"`

	ErrorPct float64 `json:"error_pct"`
	Accurate bool    `json:"accurate"`
}

// Prediction is the cached view of a device used by GET /predict.
type Prediction struct {
	DeviceID     string  `json:"device_id"`
	NextForecast float64 `json:"next_forecast"`
	WindowSize   int     `json:"window_size"`
	LastValue    float64 `json:"last_value"`
	Events       uint64  `json:"events"`
	Anomalies    uint64  `json:"anomalies"`
	UpdatedAt    int64   `json:"updated_at"`
}

// CacheUpdate is sent from shard goroutines to the Redis writer goroutine.
type CacheUpdate struct {
	Prediction Prediction
	Value      float64
	WindowSize int
}

// DeviceStats is a debug snapshot of a single device.
type DeviceStats struct {
	DeviceID     string  `json:"device_id"`
	Events       uint64  `json:"events"`
	Anomalies    uint64  `json:"anomalies"`
	Accurate     uint64  `json:"accurate"`
	Predicted    uint64  `json:"predicted"`
	WindowFilled int     `json:"window_filled"`
	WindowSize   int     `json:"window_size"`
	Mean         float64 `json:"mean"`
	NextForecast float64 `json:"next_forecast"`
	LastValue    float64 `json:"last_value"`
	AnomalyRate  float64 `json:"anomaly_rate"`
	Accuracy     float64 `json:"accuracy"`
}

// deviceState holds the ring buffer (sliding window) for one device.
// It is only ever touched by a single shard goroutine, so no lock is needed.
type deviceState struct {
	window  []float64
	idx     int
	count   int
	sum     float64
	last    float64
	events  uint64
	anom    uint64
	preds   uint64
	correct uint64
}

func newDeviceState(windowSize int) *deviceState {
	return &deviceState{window: make([]float64, windowSize)}
}

func (s *deviceState) mean() float64 {
	if s.count == 0 {
		return 0
	}
	return s.sum / float64(s.count)
}

// std computes the population standard deviation of the current window.
func (s *deviceState) std(mean float64) float64 {
	if s.count == 0 {
		return 0
	}
	var sq float64
	for i := 0; i < s.count; i++ {
		d := s.window[i] - mean
		sq += d * d
	}
	return math.Sqrt(sq / float64(s.count))
}

func (s *deviceState) push(v float64, windowSize int) {
	if s.count < windowSize {
		s.window[s.count] = v
		s.count++
		s.sum += v
		return
	}
	s.sum += v - s.window[s.idx]
	s.window[s.idx] = v
	s.idx = (s.idx + 1) % windowSize
}

// observe updates the sliding window and returns the analytics result.
// Prediction: forecast = mean of the previous window (up to 50 events).
// Anomaly: |z| > threshold, where z = (value - mean) / std of the window.
func (s *deviceState) observe(ev Event, cfg Config) Result {
	res := Result{
		DeviceID:   ev.DeviceID,
		Value:      ev.Value,
		WindowSize: cfg.WindowSize,
	}

	n := s.count
	if n > 0 {
		mean := s.sum / float64(n)
		res.Forecast = mean
		res.HasForecast = true
		res.ErrorPct = relativeError(ev.Value, mean) * 100
		res.Accurate = relativeError(ev.Value, mean) <= cfg.AccuracyTolerance
		s.preds++
		if res.Accurate {
			s.correct++
		}

		if n >= cfg.MinSamples {
			sd := s.std(mean)
			if sd > 1e-9 {
				z := (ev.Value - mean) / sd
				res.ZScore = z
				if math.Abs(z) > cfg.ZThreshold {
					res.Anomaly = true
				}
			}
		}
	}

	s.events++
	if res.Anomaly {
		s.anom++
	}
	s.push(ev.Value, cfg.WindowSize)
	s.last = ev.Value
	res.NextForecast = s.mean()
	return res
}

func (s *deviceState) prediction(deviceID string) Prediction {
	return Prediction{
		DeviceID:     deviceID,
		NextForecast: s.mean(),
		WindowSize:   s.count,
		LastValue:    s.last,
		Events:       s.events,
		Anomalies:    s.anom,
		UpdatedAt:    time.Now().Unix(),
	}
}

func (s *deviceState) stats(deviceID string, windowSize int) DeviceStats {
	st := DeviceStats{
		DeviceID:     deviceID,
		Events:       s.events,
		Anomalies:    s.anom,
		Accurate:     s.correct,
		Predicted:    s.preds,
		WindowFilled: s.count,
		WindowSize:   windowSize,
		Mean:         s.mean(),
		NextForecast: s.mean(),
		LastValue:    s.last,
	}
	if s.events > 0 {
		st.AnomalyRate = float64(s.anom) / float64(s.events)
	}
	if s.preds > 0 {
		st.Accuracy = float64(s.correct) / float64(s.preds)
	}
	return st
}

func relativeError(actual, predicted float64) float64 {
	den := math.Abs(actual)
	if den < 1e-9 {
		den = 1e-9
	}
	return math.Abs(actual-predicted) / den
}
