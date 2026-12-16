package analytics

import (
	"context"
	"math"
	"math/rand"
	"sync"
	"testing"
)

// syntheticStream emulates smooth IoT telemetry: a slowly drifting baseline
// with Gaussian sensor noise and occasional injected spikes (anomalies).
type syntheticStream struct {
	rnd         *rand.Rand
	anomalyProb float64
	spikeScale  float64
	sample      int
}

func newSyntheticStream(seed int64, anomalyProb float64) *syntheticStream {
	return &syntheticStream{
		rnd:         rand.New(rand.NewSource(seed)),
		anomalyProb: anomalyProb,
		spikeScale:  25,
	}
}

func synthBaseline(sample int) float64 {
	return 100 + 1.5*math.Sin(float64(sample)/200)
}

func (g *syntheticStream) next() float64 {
	g.sample++
	baseline := synthBaseline(g.sample)
	v := baseline + g.rnd.NormFloat64()*1.0
	if g.anomalyProb > 0 && g.rnd.Float64() < g.anomalyProb {
		mag := g.spikeScale + g.rnd.Float64()*10
		if g.rnd.Intn(2) == 0 {
			v += mag
		} else {
			v -= mag
		}
	}
	return v
}

func TestRollingAverageForecast(t *testing.T) {
	cfg := Config{WindowSize: 3, ZThreshold: 2, MinSamples: 3, AccuracyTolerance: 0.1}
	cfg = cfg.withDefaults()
	st := newDeviceState(cfg.WindowSize)

	vals := []float64{10, 20, 30, 40, 50}
	var results []Result
	for i, v := range vals {
		r := st.observe(Event{DeviceID: "d1", Value: v}, cfg)
		results = append(results, r)
		if i == 0 {
			if r.HasForecast {
				t.Fatalf("first event must not have a forecast")
			}
			continue
		}
	}
	// Forecast for the 4th value (40) is mean(10,20,30) = 20.
	if got := results[3].Forecast; got != 20 {
		t.Fatalf("forecast for 4th event = %v, want 20", got)
	}
	// Forecast for the 5th value (50) is mean(20,30,40) = 30.
	if got := results[4].Forecast; got != 30 {
		t.Fatalf("forecast for 5th event = %v, want 30", got)
	}
	// Next forecast after (30,40,50) is 40.
	if got := results[4].NextForecast; got != 40 {
		t.Fatalf("next forecast = %v, want 40", got)
	}
	if got := st.count; got != 3 {
		t.Fatalf("window count = %d, want 3", got)
	}
}

func TestZScoreDetectsSpike(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MinSamples = 20
	st := newDeviceState(cfg.WindowSize)

	for i := 0; i < 40; i++ {
		v := 100.0
		if i%2 == 0 {
			v = 99.0
		} else {
			v = 101.0
		}
		r := st.observe(Event{DeviceID: "d1", Value: v}, cfg)
		if r.Anomaly {
			t.Fatalf("unexpected anomaly on normal value %v (z=%v)", v, r.ZScore)
		}
	}
	spike := st.observe(Event{DeviceID: "d1", Value: 120}, cfg)
	if !spike.Anomaly {
		t.Fatalf("expected spike to be flagged as anomaly, z=%v", spike.ZScore)
	}
	if math.Abs(spike.ZScore) < cfg.ZThreshold {
		t.Fatalf("z-score = %v, want |z| > %v", spike.ZScore, cfg.ZThreshold)
	}
}

func TestAnomalyFalsePositiveRate(t *testing.T) {
	cfg := DefaultConfig()
	st := newDeviceState(cfg.WindowSize)
	gen := newSyntheticStream(42, 0) // pure normal noise, no injected anomalies

	const total = 20000
	const warmup = 200
	anomalies := 0
	evaluated := 0
	for i := 0; i < total; i++ {
		r := st.observe(Event{DeviceID: "fp", Value: gen.next()}, cfg)
		if i < warmup {
			continue
		}
		evaluated++
		if r.Anomaly {
			anomalies++
		}
	}
	fpRate := float64(anomalies) / float64(evaluated)
	t.Logf("false positive rate = %.4f (%d/%d)", fpRate, anomalies, evaluated)
	if fpRate >= 0.10 {
		t.Fatalf("false positive rate %.4f exceeds 10%%", fpRate)
	}
}

func TestPredictionAccuracyAndDetection(t *testing.T) {
	cfg := DefaultConfig()
	st := newDeviceState(cfg.WindowSize)
	gen := newSyntheticStream(7, 0.02) // 2% injected anomalies

	const total = 20000
	correct, predicted, anomalies := 0, 0, 0
	var tp, fp, fn, tn int
	for i := 0; i < total; i++ {
		v := gen.next()
		isSpike := math.Abs(v-synthBaseline(gen.sample)) > 15
		r := st.observe(Event{DeviceID: "acc", Value: v}, cfg)
		if r.HasForecast {
			predicted++
			if r.Accurate {
				correct++
			}
		}
		if r.Anomaly {
			anomalies++
		}
		switch {
		case isSpike && r.Anomaly:
			tp++
		case isSpike && !r.Anomaly:
			fn++
		case !isSpike && r.Anomaly:
			fp++
		default:
			tn++
		}
	}
	accuracy := float64(correct) / float64(predicted)
	fpRate := float64(fp) / float64(fp+tn)
	recall := float64(tp) / float64(tp+fn)
	precision := float64(tp) / float64(tp+fp)
	t.Logf("prediction accuracy = %.4f (%d/%d), anomalies = %d, TP=%d FP=%d FN=%d",
		accuracy, correct, predicted, anomalies, tp, fp, fn)
	t.Logf("detection: recall = %.4f, precision = %.4f, false positive rate = %.4f",
		recall, precision, fpRate)
	if accuracy <= 0.70 {
		t.Fatalf("prediction accuracy %.4f is not above 70%%", accuracy)
	}
	if tp == 0 {
		t.Fatalf("expected injected anomalies to be detected")
	}
	if fpRate >= 0.10 {
		t.Fatalf("false positive rate %.4f exceeds 10%%", fpRate)
	}
	if recall < 0.90 {
		t.Fatalf("anomaly recall %.4f is below 90%%", recall)
	}
}

func TestEngineConcurrentShards(t *testing.T) {
	cfg := DefaultConfig()
	engine := NewEngine(cfg, 4)
	engine.Start()
	defer engine.Stop()

	const workers = 16
	const perWorker = 200
	devices := []string{"dev-1", "dev-2", "dev-3", "dev-4"}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				_, err := engine.Ingest(context.Background(), Event{
					DeviceID: devices[i%len(devices)],
					Value:    100 + float64(i%5),
				})
				if err != nil {
					t.Errorf("ingest error: %v", err)
				}
				if i%10 == 0 {
					if _, err := engine.Predict(context.Background(), devices[i%len(devices)]); err != nil {
						t.Errorf("predict error: %v", err)
					}
				}
			}
		}(w)
	}
	wg.Wait()

	events, anomalies, predicted, accurate := engine.Totals()
	if want := uint64(workers * perWorker); events != want {
		t.Fatalf("events = %d, want %d", events, want)
	}
	if anomalies > events {
		t.Fatalf("anomalies = %d > events = %d", anomalies, events)
	}
	if predicted != events-uint64(len(devices)) {
		t.Fatalf("predicted = %d, want %d", predicted, events-uint64(len(devices)))
	}
	if accurate > predicted {
		t.Fatalf("accurate = %d > predicted = %d", accurate, predicted)
	}
	if engine.ActiveDevices() != int64(len(devices)) {
		t.Fatalf("active devices = %d, want %d", engine.ActiveDevices(), len(devices))
	}
}
