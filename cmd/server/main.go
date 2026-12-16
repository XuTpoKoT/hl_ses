package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/example/hl-ses/internal/analytics"
	"github.com/example/hl-ses/internal/cache"
	"github.com/example/hl-ses/internal/metrics"
	"github.com/example/hl-ses/internal/server"
)

var version = "dev"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel()}))
	slog.SetDefault(logger)

	cfg := analytics.DefaultConfig()
	cfg.WindowSize = envInt("WINDOW_SIZE", cfg.WindowSize)
	cfg.ZThreshold = envFloat("Z_THRESHOLD", cfg.ZThreshold)
	cfg.MinSamples = envInt("MIN_SAMPLES", cfg.MinSamples)
	cfg.AccuracyTolerance = envFloat("ACCURACY_TOLERANCE", cfg.AccuracyTolerance)
	shards := envInt("SHARDS", 4)

	port := env("PORT", "8080")
	pprofAddr := env("PPROF_ADDR", ":6060")
	redisAddr := env("REDIS_ADDR", "localhost:6379")
	redisPassword := env("REDIS_PASSWORD", "")
	redisDB := envInt("REDIS_DB", 0)
	cacheTTL := time.Duration(envInt("CACHE_TTL_MS", 30000)) * time.Millisecond

	m := metrics.New(version)
	m.AnalyticsWindow.Set(float64(cfg.WindowSize))

	store := cache.New(redisAddr, redisPassword, redisDB, cacheTTL)
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 2*time.Second)
	if err := store.Ping(pingCtx); err != nil {
		logger.Warn("redis is not reachable at startup; running with cache misses", "addr", redisAddr, "error", err)
	} else {
		logger.Info("redis connected", "addr", redisAddr, "ttl", cacheTTL.String())
	}
	cancelPing()

	engine := analytics.NewEngine(cfg, shards)
	engine.Start()

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Redis async writer goroutine.
	go store.StartWriter(rootCtx, engine.CacheUpdates(), logger)
	// 1-second RPS gauge updater goroutine.
	m.StartRPSCounter(rootCtx)

	srv := server.New(engine, store, m, logger)
	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	var pprofServer *http.Server
	if pprofAddr != "" {
		pprofMux := http.NewServeMux()
		pprofMux.HandleFunc("/debug/pprof/", pprof.Index)
		pprofMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		pprofMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		pprofMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		pprofMux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		pprofServer = &http.Server{
			Addr:              pprofAddr,
			Handler:           pprofMux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			logger.Info("pprof server listening", "addr", pprofAddr)
			if err := pprofServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("pprof server failed", "error", err)
			}
		}()
	}

	go func() {
		logger.Info("http server listening",
			"addr", httpServer.Addr,
			"version", version,
			"window_size", cfg.WindowSize,
			"z_threshold", cfg.ZThreshold,
			"shards", shards,
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err)
			stop()
		}
	}()

	<-rootCtx.Done()
	logger.Info("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	if pprofServer != nil {
		_ = pprofServer.Shutdown(shutdownCtx)
	}
	engine.Stop()
	_ = store.Close()
	logger.Info("stopped")
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func envFloat(key string, def float64) float64 {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return f
}

func logLevel() slog.Level {
	switch env("LOG_LEVEL", "info") {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
