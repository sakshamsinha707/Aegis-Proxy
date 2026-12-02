package proxy

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"aegis-proxy/internal/config"
)

// startHealthChecks launches one background probe goroutine per health-checked
// upstream target in snap and returns a stop function that cancels and waits
// for all probe goroutines to exit cleanly.
func startHealthChecks(parent context.Context, snap *Snapshot, logger *slog.Logger) func() {
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup

	// Dedicated transport for control-plane health probes so probe keep-alive
	// pools stay isolated from data-plane connection limits.
	probeTransport := &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     30 * time.Second,
	}

	for _, route := range snap.Router.Routes() {
		if !route.HealthCheck.Enabled {
			continue
		}
		hc := route.HealthCheck
		client := &http.Client{
			Transport: probeTransport,
			Timeout:   hc.Timeout.Duration,
		}
		for _, target := range route.Targets {
			wg.Add(1)
			go func(r *Route, t *Target, cfg config.HealthCheckConfig, c *http.Client) {
				defer wg.Done()
				runTargetProbeLoop(ctx, r.ID, t, cfg, c, logger)
			}(route, target, hc, client)
		}
	}

	return func() {
		cancel()
		wg.Wait()
		probeTransport.CloseIdleConnections()
	}
}

func runTargetProbeLoop(
	ctx context.Context,
	routeID string,
	target *Target,
	hc config.HealthCheckConfig,
	client *http.Client,
	logger *slog.Logger,
) {
	probeURL := buildHealthURL(target.URL, hc.Path)
	consecutiveFails := 0
	consecutiveOKs := 0

	checkOnce := func() {
		ok, statusCode, err := probeEndpoint(ctx, client, probeURL)
		if ctx.Err() != nil {
			return
		}

		if ok {
			consecutiveFails = 0
			consecutiveOKs++
			if !target.IsHealthy() && consecutiveOKs >= hc.HealthyThreshold {
				target.SetHealthy(true)
				logger.Info("upstream recovered and marked healthy",
					"route_id", routeID,
					"upstream", target.URL.Host,
					"consecutive_ok", consecutiveOKs,
				)
			}
			return
		}

		consecutiveOKs = 0
		consecutiveFails++
		if target.IsHealthy() && consecutiveFails >= hc.UnhealthyThreshold {
			target.SetHealthy(false)
			logger.Warn("upstream failed health checks and removed from rotation",
				"route_id", routeID,
				"upstream", target.URL.Host,
				"status_code", statusCode,
				"error", err,
				"consecutive_failures", consecutiveFails,
			)
		}
	}

	// Probe immediately on startup/reload so dead targets are evicted without waiting a full interval.
	checkOnce()

	ticker := time.NewTicker(hc.Interval.Duration)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkOnce()
		}
	}
}

func probeEndpoint(ctx context.Context, client *http.Client, probeURL string) (bool, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, probeURL, nil)
	if err != nil {
		return false, 0, err
	}

	resp, err := client.Do(req)
	if err != nil {
		return false, 0, err
	}
	// Drain a bounded body so keep-alive connections can be reused without unbounded reads.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	return resp.StatusCode >= 200 && resp.StatusCode < 300, resp.StatusCode, nil
}

func buildHealthURL(base *url.URL, healthPath string) string {
	cloned := *base
	if !strings.HasPrefix(healthPath, "/") {
		healthPath = "/" + healthPath
	}
	cloned.Path = healthPath
	cloned.RawPath = ""
	cloned.RawQuery = ""
	cloned.Fragment = ""
	return cloned.String()
}
