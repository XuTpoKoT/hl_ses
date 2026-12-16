package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/example/hl-ses/internal/analytics"
)

// Store is a Redis-backed cache-aside store for device predictions and the
// last N raw events of each device. All methods are safe to call on a nil
// store (cache disabled) and degrade to cache misses, so the service keeps
// working if Redis is unavailable.
type Store struct {
	client *redis.Client
	ttl    time.Duration
	prefix string

	hits   atomic.Uint64
	misses atomic.Uint64
}

// New creates a Redis client. It does not fail if Redis is unreachable:
// call Ping separately to report connectivity.
func New(addr, password string, db int, ttl time.Duration) *Store {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DB:           db,
		PoolSize:     64,
		MinIdleConns: 8,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
	})
	return &Store{
		client: client,
		ttl:    ttl,
		prefix: "hl:pred:",
	}
}

func (s *Store) predKey(deviceID string) string   { return s.prefix + deviceID }
func (s *Store) eventsKey(deviceID string) string { return "hl:events:" + deviceID }

// Ping checks Redis connectivity.
func (s *Store) Ping(ctx context.Context) error {
	if s == nil || s.client == nil {
		return errors.New("redis cache is disabled")
	}
	return s.client.Ping(ctx).Err()
}

// Close closes the underlying Redis pool.
func (s *Store) Close() error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Close()
}

// GetPrediction returns the cached aggregate prediction for a device
// (cache-aside read). It is a single GET returning a small JSON document.
func (s *Store) GetPrediction(ctx context.Context, deviceID string) (analytics.Prediction, bool) {
	if s == nil || s.client == nil {
		return analytics.Prediction{}, false
	}
	raw, err := s.client.Get(ctx, s.predKey(deviceID)).Bytes()
	if err != nil {
		s.misses.Add(1)
		return analytics.Prediction{}, false
	}
	var p analytics.Prediction
	if err := json.Unmarshal(raw, &p); err != nil {
		s.misses.Add(1)
		return analytics.Prediction{}, false
	}
	s.hits.Add(1)
	return p, true
}

// SetPrediction writes a prediction with the configured TTL.
func (s *Store) SetPrediction(ctx context.Context, p analytics.Prediction) error {
	if s == nil || s.client == nil {
		return nil
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("marshal prediction: %w", err)
	}
	return s.client.Set(ctx, s.predKey(p.DeviceID), raw, s.ttl).Err()
}

// RecomputePrediction is the cache-miss path: it loads the raw sliding
// window (up to 50 values) from Redis and recomputes the rolling average.
// Misses the cache update counter (not the hit counter) and returns false if
// the event list is not available so the caller can fall back to the engine.
func (s *Store) RecomputePrediction(ctx context.Context, deviceID string, windowSize int) (analytics.Prediction, bool) {
	if s == nil || s.client == nil {
		return analytics.Prediction{}, false
	}
	if windowSize <= 0 {
		windowSize = 50
	}
	vals, err := s.client.LRange(ctx, s.eventsKey(deviceID), 0, int64(windowSize-1)).Result()
	if err != nil || len(vals) == 0 {
		return analytics.Prediction{}, false
	}

	// Values are pushed with LPUSH, so the newest value is at index 0.
	var sum float64
	var last float64
	n := 0
	for i, raw := range vals {
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			continue
		}
		sum += v
		if i == 0 {
			last = v
		}
		n++
	}
	if n == 0 {
		return analytics.Prediction{}, false
	}
	return analytics.Prediction{
		DeviceID:     deviceID,
		NextForecast: sum / float64(n),
		WindowSize:   n,
		LastValue:    last,
		UpdatedAt:    time.Now().Unix(),
	}, true
}

// StartWriter consumes updates from the analytics engine and writes them to
// Redis asynchronously, keeping Redis latency off the ingest hot path. Each
// update is written as a single pipeline: SET prediction + LPUSH/TRIM of the
// raw events list. It exits when ctx is cancelled.
func (s *Store) StartWriter(ctx context.Context, updates <-chan analytics.CacheUpdate, logger *slog.Logger) {
	if s == nil || s.client == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case u, ok := <-updates:
			if !ok {
				return
			}
			opCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			if err := s.writeUpdate(opCtx, u); err != nil && logger != nil {
				logger.Debug("redis write failed", "device_id", u.Prediction.DeviceID, "error", err)
			}
			cancel()
		}
	}
}

func (s *Store) writeUpdate(ctx context.Context, u analytics.CacheUpdate) error {
	raw, err := json.Marshal(u.Prediction)
	if err != nil {
		return fmt.Errorf("marshal prediction: %w", err)
	}
	window := u.WindowSize
	if window <= 0 {
		window = 50
	}
	evKey := s.eventsKey(u.Prediction.DeviceID)
	pipe := s.client.TxPipeline()
	pipe.Set(ctx, s.predKey(u.Prediction.DeviceID), raw, s.ttl)
	pipe.LPush(ctx, evKey, strconv.FormatFloat(u.Value, 'f', -1, 64))
	pipe.LTrim(ctx, evKey, 0, int64(window-1))
	pipe.Expire(ctx, evKey, s.ttl)
	_, err = pipe.Exec(ctx)
	return err
}

// RecordMiss increments the miss counter for lookups that bypassed or missed
// the aggregate cache (e.g. ?nocache=1 or an expired key).
func (s *Store) RecordMiss() {
	if s != nil {
		s.misses.Add(1)
	}
}

// Stats returns cache hit/miss counters for /api/v1/stats.
func (s *Store) Stats() (hits, misses uint64) {
	if s == nil {
		return 0, 0
	}
	return s.hits.Load(), s.misses.Load()
}
