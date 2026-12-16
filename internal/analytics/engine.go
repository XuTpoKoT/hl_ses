package analytics

import (
	"context"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"
)

// Engine is a sharded analytics pipeline. Every shard is a dedicated
// goroutine that owns its device states; events and prediction requests
// are passed to it over channels, so device state is never shared between
// goroutines and no mutexes are required on the hot path.
type Engine struct {
	cfg     Config
	shards  []*shard
	cacheCh chan CacheUpdate
	wg      sync.WaitGroup
	started bool

	active    atomic.Int64
	events    atomic.Uint64
	anomalies atomic.Uint64
	predicted atomic.Uint64
	accurate  atomic.Uint64
}

type shard struct {
	ch     chan *request
	states map[string]*deviceState
}

type request struct {
	event    *Event
	deviceID string
	stats    bool
	reply    chan response
}

type response struct {
	result     Result
	prediction Prediction
	stats      DeviceStats
}

// NewEngine creates an engine with the given number of shard goroutines.
func NewEngine(cfg Config, shards int) *Engine {
	cfg = cfg.withDefaults()
	if shards <= 0 {
		shards = 4
	}
	e := &Engine{
		cfg:     cfg,
		shards:  make([]*shard, shards),
		cacheCh: make(chan CacheUpdate, 8192),
	}
	for i := range e.shards {
		e.shards[i] = &shard{
			ch:     make(chan *request, 256),
			states: make(map[string]*deviceState),
		}
	}
	return e
}

// Start launches all shard worker goroutines.
func (e *Engine) Start() {
	if e.started {
		return
	}
	e.started = true
	for _, sh := range e.shards {
		e.wg.Add(1)
		go e.runShard(sh)
	}
}

// Stop closes the shard channels and waits for workers to finish.
func (e *Engine) Stop() {
	if !e.started {
		return
	}
	for _, sh := range e.shards {
		close(sh.ch)
	}
	e.wg.Wait()
}

func (e *Engine) runShard(sh *shard) {
	defer e.wg.Done()
	for req := range sh.ch {
		switch {
		case req.event != nil:
			st := sh.states[req.event.DeviceID]
			if st == nil {
				st = newDeviceState(e.cfg.WindowSize)
				sh.states[req.event.DeviceID] = st
				e.active.Add(1)
			}
			res := st.observe(*req.event, e.cfg)
			e.events.Add(1)
			if res.Anomaly {
				e.anomalies.Add(1)
			}
			if res.HasForecast {
				e.predicted.Add(1)
				if res.Accurate {
					e.accurate.Add(1)
				}
			}
			req.reply <- response{result: res}
			// Non-blocking hand-off to the Redis cache writer goroutine.
			update := CacheUpdate{
				Prediction: st.prediction(req.event.DeviceID),
				Value:      res.Value,
				WindowSize: e.cfg.WindowSize,
			}
			select {
			case e.cacheCh <- update:
			default:
			}
		case req.stats:
			st := sh.states[req.deviceID]
			if st == nil {
				req.reply <- response{stats: DeviceStats{DeviceID: req.deviceID, WindowSize: e.cfg.WindowSize}}
				continue
			}
			req.reply <- response{stats: st.stats(req.deviceID, e.cfg.WindowSize)}
		default:
			st := sh.states[req.deviceID]
			if st == nil {
				req.reply <- response{prediction: Prediction{DeviceID: req.deviceID, UpdatedAt: time.Now().Unix()}}
				continue
			}
			req.reply <- response{prediction: st.prediction(req.deviceID)}
		}
	}
}

func (e *Engine) shardIndex(deviceID string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(deviceID))
	return int(h.Sum32()) % len(e.shards)
}

func (e *Engine) send(ctx context.Context, key string, req *request) (response, error) {
	reply := make(chan response, 1)
	req.reply = reply
	sh := e.shards[e.shardIndex(key)]
	select {
	case sh.ch <- req:
	case <-ctx.Done():
		return response{}, ctx.Err()
	}
	select {
	case resp := <-reply:
		return resp, nil
	case <-ctx.Done():
		return response{}, ctx.Err()
	}
}

// Ingest sends one event to the shard that owns the device and returns the
// computed analytics result synchronously.
func (e *Engine) Ingest(ctx context.Context, ev Event) (Result, error) {
	evCopy := ev
	resp, err := e.send(ctx, ev.DeviceID, &request{event: &evCopy})
	if err != nil {
		return Result{}, err
	}
	return resp.result, nil
}

// Predict returns the rolling-average forecast for the next event.
func (e *Engine) Predict(ctx context.Context, deviceID string) (Prediction, error) {
	resp, err := e.send(ctx, deviceID, &request{deviceID: deviceID})
	if err != nil {
		return Prediction{}, err
	}
	return resp.prediction, nil
}

// DeviceStats returns per-device counters and current forecast.
func (e *Engine) DeviceStats(ctx context.Context, deviceID string) (DeviceStats, error) {
	resp, err := e.send(ctx, deviceID, &request{deviceID: deviceID, stats: true})
	if err != nil {
		return DeviceStats{}, err
	}
	return resp.stats, nil
}

// CacheUpdates returns the channel consumed by the Redis cache writer.
func (e *Engine) CacheUpdates() <-chan CacheUpdate { return e.cacheCh }

// Config returns the effective analytics configuration.
func (e *Engine) Config() Config { return e.cfg }

// ActiveDevices returns the number of devices currently tracked.
func (e *Engine) ActiveDevices() int64 { return e.active.Load() }

// Totals returns cumulative counters: events, anomalies, predictions, accurate.
func (e *Engine) Totals() (events, anomalies, predicted, accurate uint64) {
	return e.events.Load(), e.anomalies.Load(), e.predicted.Load(), e.accurate.Load()
}
