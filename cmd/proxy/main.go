package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"aegis-proxy/internal/config"
	"aegis-proxy/internal/proxy"
)

func main() {
	configPath := flag.String("config", "configs/config.json", "path to JSON configuration file")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("failed to load initial config", "path", *configPath, "error", err)
		os.Exit(1)
	}

	handler, err := proxy.NewHandler(cfg, logger)
	if err != nil {
		logger.Error("failed to initialize proxy handler", "error", err)
		os.Exit(1)
	}

	srv := &http.Server{
		Addr:              cfg.Server.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout.Duration,
		ReadTimeout:       cfg.Server.ReadTimeout.Duration,
		WriteTimeout:      cfg.Server.WriteTimeout.Duration,
		IdleTimeout:       cfg.Server.IdleTimeout.Duration,
		MaxHeaderBytes:    cfg.Server.MaxHeaderBytes,
	}

	var adminSrv *http.Server
	if cfg.Admin.Enabled {
		adminSrv = &http.Server{
			Addr:              cfg.Admin.ListenAddr,
			Handler:           buildAdminHandler(cfg.Admin, handler),
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      60 * time.Second, // Allows 30s CPU pprof captures.
			IdleTimeout:       60 * time.Second,
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	handler.Start(ctx)
	go watchConfig(ctx, *configPath, cfg.Server.ReloadInterval.Duration, handler, logger)

	errCh := make(chan error, 2)
	go func() {
		logger.Info("starting L7 reverse proxy",
			"listen_addr", cfg.Server.ListenAddr,
			"routes", len(cfg.Routes),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	if adminSrv != nil {
		go func() {
			logger.Info("starting isolated admin server",
				"listen_addr", cfg.Admin.ListenAddr,
				"metrics_enabled", cfg.Admin.MetricsEnabled,
				"pprof_enabled", cfg.Admin.PprofEnabled,
				"auth_protected", cfg.Admin.AuthToken != "",
			)
			if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	select {
	case err := <-errCh:
		logger.Error("http server error", "error", err)
		os.Exit(1)
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining active connections",
			"timeout", cfg.Server.ShutdownTimeout.Duration.String(),
		)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout.Duration)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
		_ = srv.Close()
	}
	if adminSrv != nil {
		if err := adminSrv.Shutdown(shutdownCtx); err != nil {
			logger.Error("admin server shutdown failed", "error", err)
			_ = adminSrv.Close()
		}
	}
	handler.Stop()
	handler.CloseIdleConnections()
	logger.Info("proxy stopped cleanly")
}

func buildAdminHandler(adminCfg config.AdminConfig, handler *proxy.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	if adminCfg.MetricsEnabled {
		mux.Handle("/metrics", handler.Metrics().Handler(handler.UpstreamSamples))
	}

	if adminCfg.PprofEnabled {
		// Explicitly mount pprof on the isolated admin mux instead of http.DefaultServeMux.
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}

	if adminCfg.AuthToken == "" {
		return mux
	}
	return bearerAuthMiddleware(adminCfg.AuthToken, mux)
}

func bearerAuthMiddleware(expectedToken string, next http.Handler) http.Handler {
	expected := []byte(expectedToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Keep /healthz unauthenticated for container orchestrator liveness probes.
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		auth := r.Header.Get("Authorization")
		const prefix = "Bearer "
		if !strings.HasPrefix(auth, prefix) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		given := []byte(strings.TrimPrefix(auth, prefix))
		if subtle.ConstantTimeCompare(given, expected) != 1 {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// watchConfig polls the config file's SHA-256 digest and reloads the proxy
// snapshot when valid changes are detected. Content hashing avoids spurious
// reloads and works reliably across editors and container bind mounts.
func watchConfig(
	ctx context.Context,
	path string,
	interval time.Duration,
	handler *proxy.Handler,
	logger *slog.Logger,
) {
	if interval <= 0 {
		interval = 2 * time.Second
	}

	lastHash, err := fileSHA256(path)
	if err != nil {
		logger.Warn("unable to hash initial config for watcher", "path", path, "error", err)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			currentHash, err := fileSHA256(path)
			if err != nil {
				logger.Warn("config watch read failed", "path", path, "error", err)
				continue
			}
			if currentHash == lastHash {
				continue
			}

			nextCfg, err := config.Load(path)
			if err != nil {
				logger.Error("config reload rejected; keeping previous config", "path", path, "error", err)
				lastHash = currentHash
				continue
			}

			if err := handler.Reload(nextCfg); err != nil {
				logger.Error("proxy reload failed; keeping previous config", "path", path, "error", err)
				lastHash = currentHash
				continue
			}

			lastHash = currentHash
			if nextCfg.Server.ReloadInterval.Duration > 0 && nextCfg.Server.ReloadInterval.Duration != interval {
				interval = nextCfg.Server.ReloadInterval.Duration
				ticker.Reset(interval)
				logger.Info("updated config reload interval", "reload_interval", interval.String())
			}
			logger.Info("reloaded proxy configuration", "routes", len(nextCfg.Routes))
		}
	}
}

func fileSHA256(path string) ([32]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}
