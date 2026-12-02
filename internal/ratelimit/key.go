package ratelimit

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"

	"aegis-proxy/internal/config"
)

// ExtractIdentity derives the client identifier for rate limiting based on route policy.
// By default it uses RemoteAddr rather than X-Forwarded-For so untrusted clients
// cannot bypass limits by spoofing forwarded headers.
func ExtractIdentity(r *http.Request, cfg config.RateLimitConfig) string {
	switch cfg.KeyBy {
	case config.KeyStrategyAPIKey:
		headerName := cfg.HeaderName
		if headerName == "" {
			headerName = "X-API-Key"
		}
		if raw := strings.TrimSpace(r.Header.Get(headerName)); raw != "" {
			return "key:" + sanitizeKeyPart(raw)
		}
		return "ip:" + extractClientIP(r, cfg.TrustProxyHeaders)
	case config.KeyStrategyHeader:
		if raw := strings.TrimSpace(r.Header.Get(cfg.HeaderName)); raw != "" {
			return "hdr:" + sanitizeKeyPart(raw)
		}
		return "ip:" + extractClientIP(r, cfg.TrustProxyHeaders)
	case config.KeyStrategyIP:
		fallthrough
	default:
		return "ip:" + extractClientIP(r, cfg.TrustProxyHeaders)
	}
}

// FormatRedisKey namespaces rate-limit state per algorithm, route, and client identity.
func FormatRedisKey(routeID string, algo config.RateLimitAlgorithm, identity string) string {
	return fmt.Sprintf("aegis:rl:%s:%s:%s", algo, routeID, identity)
}

func extractClientIP(r *http.Request, trustProxyHeaders bool) string {
	if trustProxyHeaders {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			parts := strings.Split(xff, ",")
			for _, p := range parts {
				candidate := strings.TrimSpace(p)
				if addr, err := netip.ParseAddr(candidate); err == nil {
					return addr.String()
				}
			}
		}
		if xrip := strings.TrimSpace(r.Header.Get("X-Real-IP")); xrip != "" {
			if addr, err := netip.ParseAddr(xrip); err == nil {
				return addr.String()
			}
		}
	}

	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	if addr, err := netip.ParseAddr(strings.TrimSpace(r.RemoteAddr)); err == nil {
		return addr.String()
	}
	return "unknown"
}

// sanitizeKeyPart hashes overly long header values so malicious callers cannot
// inflate Redis key memory with multi-kilobyte API keys.
func sanitizeKeyPart(raw string) string {
	if len(raw) <= 64 && !strings.ContainsAny(raw, " \t\r\n:") {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	return "sha256:" + hex.EncodeToString(sum[:16])
}
