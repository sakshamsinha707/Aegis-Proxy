package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadValidConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	content := `{
		"server": {
			"listen_addr": ":9090",
			"read_header_timeout": "2s",
			"write_timeout": "20s"
		},
		"transport": {
			"response_header_timeout": "5s"
		},
		"routes": [
			{
				"id": "svc-a",
				"path_prefix": "/a",
				"upstreams": [{"url": "http://127.0.0.1:9001"}]
			}
		]
	}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}

	if cfg.Server.ReadHeaderTimeout.Duration != 2*time.Second {
		t.Fatalf("expected 2s read_header_timeout, got %v", cfg.Server.ReadHeaderTimeout.Duration)
	}
	if cfg.Transport.MaxIdleConnsPerHost != 128 {
		t.Fatalf("expected default MaxIdleConnsPerHost=128, got %d", cfg.Transport.MaxIdleConnsPerHost)
	}
	if cfg.Routes[0].Strategy != StrategyRoundRobin {
		t.Fatalf("expected default strategy round_robin, got %s", cfg.Routes[0].Strategy)
	}
}

func TestValidateRejectsInvalidConfigs(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{
			name: "no routes",
			cfg: Config{
				Server:    ServerConfig{ReadHeaderTimeout: Duration{time.Second}},
				Transport: TransportConfig{MaxIdleConns: 10, MaxIdleConnsPerHost: 5},
			},
		},
		{
			name: "response header timeout >= write timeout",
			cfg: Config{
				Server: ServerConfig{
					ReadHeaderTimeout: Duration{time.Second},
					WriteTimeout:      Duration{5 * time.Second},
				},
				Transport: TransportConfig{
					ResponseHeaderTimeout: Duration{5 * time.Second},
					MaxIdleConns:          10,
					MaxIdleConnsPerHost:   5,
				},
				Routes: []RouteConfig{{
					ID:         "r1",
					PathPrefix: "/",
					Strategy:   StrategyRoundRobin,
					Upstreams:  []UpstreamConfig{{URL: "http://127.0.0.1:9001"}},
				}},
			},
		},
		{
			name: "duplicate route prefix",
			cfg: Config{
				Server:    ServerConfig{ReadHeaderTimeout: Duration{time.Second}},
				Transport: TransportConfig{MaxIdleConns: 10, MaxIdleConnsPerHost: 5},
				Routes: []RouteConfig{
					{ID: "r1", PathPrefix: "/api", Strategy: StrategyRoundRobin, Upstreams: []UpstreamConfig{{URL: "http://127.0.0.1:9001"}}},
					{ID: "r2", PathPrefix: "/api", Strategy: StrategyRoundRobin, Upstreams: []UpstreamConfig{{URL: "http://127.0.0.1:9002"}}},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}
