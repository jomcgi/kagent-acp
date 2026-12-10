// Package kagent implements a lightweight, dependency-minimal client for
// upstream kagent (kagent.api.v1 gRPC + A2A v1.0 JSON-RPC/SSE) using the
// caller's own identity.
package kagent

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/metadata"
)

// AuthConfig configures how the client authenticates to kagent as the caller.
type AuthConfig struct {
	// OIDC optionally handles native browser sign-in (Device Flow / PKCE) and refresh.
	OIDC *OIDCAuthenticator
	// Token is a static bearer token.
	Token string
	// TokenFile is a path to a bearer token file (re-read periodically on rotation).
	TokenFile string
	// TokenCmd is a shell command that prints either a raw bearer token or a
	// Kubernetes client.authentication.k8s.io ExecCredential JSON document.
	TokenCmd string
	// Headers are optional static HTTP/gRPC headers (e.g. trusted-proxy headers).
	Headers map[string]string
	// RefreshMargin refreshes expiring tokens this long before expiration.
	RefreshMargin time.Duration
	// DefaultTTL bounds caching when a command token has no parseable expiry.
	DefaultTTL time.Duration
}

// AuthProvider supplies caller credentials for HTTP and gRPC requests.
type AuthProvider struct {
	cfg AuthConfig

	mu        sync.Mutex
	cached    string
	expiresAt time.Time
}

// NewAuthProvider creates an AuthProvider from cfg.
func NewAuthProvider(cfg AuthConfig) *AuthProvider {
	if cfg.RefreshMargin <= 0 {
		cfg.RefreshMargin = 30 * time.Second
	}
	if cfg.DefaultTTL <= 0 {
		cfg.DefaultTTL = 5 * time.Minute
	}
	return &AuthProvider{cfg: cfg}
}

// BearerToken returns the current bearer token, or "" if no token source is configured.
func (a *AuthProvider) BearerToken(ctx context.Context) (string, error) {
	if a == nil {
		return "", nil
	}
	if t := strings.TrimSpace(a.cfg.Token); t != "" {
		return t, nil
	}
	if a.cfg.OIDC != nil {
		return a.cfg.OIDC.BearerToken(ctx)
	}

	a.mu.Lock()
	if a.cached != "" && time.Now().Before(a.expiresAt) {
		tok := a.cached
		a.mu.Unlock()
		return tok, nil
	}
	a.mu.Unlock()

	if path := strings.TrimSpace(a.cfg.TokenFile); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("kagent auth: read token file %s: %w", path, err)
		}
		tok := strings.TrimSpace(string(raw))
		if tok == "" {
			return "", fmt.Errorf("kagent auth: token file %s is empty", path)
		}
		exp := time.Now().Add(time.Minute)
		if jwtExp, ok := parseJWTExpiry(tok); ok && jwtExp.Before(exp) {
			exp = jwtExp.Add(-a.cfg.RefreshMargin)
		}
		a.mu.Lock()
		a.cached = tok
		a.expiresAt = exp
		a.mu.Unlock()
		return tok, nil
	}

	if cmdStr := strings.TrimSpace(a.cfg.TokenCmd); cmdStr != "" {
		tok, exp, err := runTokenCommand(ctx, cmdStr, a.cfg.DefaultTTL, a.cfg.RefreshMargin)
		if err != nil {
			return "", err
		}
		a.mu.Lock()
		a.cached = tok
		a.expiresAt = exp
		a.mu.Unlock()
		return tok, nil
	}

	return "", nil
}

// Invalidate clears any cached dynamic token so the next request re-fetches it.
func (a *AuthProvider) Invalidate() {
	if a == nil {
		return
	}
	a.mu.Lock()
	a.cached = ""
	a.expiresAt = time.Time{}
	a.mu.Unlock()
}

// ApplyHTTP attaches caller headers and Authorization to req.
func (a *AuthProvider) ApplyHTTP(ctx context.Context, req *http.Request) error {
	if a == nil {
		return nil
	}
	for k, v := range a.cfg.Headers {
		if strings.TrimSpace(k) != "" {
			req.Header.Set(k, v)
		}
	}
	tok, err := a.BearerToken(ctx)
	if err != nil {
		return err
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	return nil
}

// OutgoingGRPCContext attaches caller headers and Authorization to gRPC metadata.
func (a *AuthProvider) OutgoingGRPCContext(ctx context.Context) (context.Context, error) {
	if a == nil {
		return ctx, nil
	}
	pairs := make([]string, 0, 2*len(a.cfg.Headers)+2)
	for k, v := range a.cfg.Headers {
		k = strings.ToLower(strings.TrimSpace(k))
		if k != "" {
			pairs = append(pairs, k, v)
		}
	}
	tok, err := a.BearerToken(ctx)
	if err != nil {
		return ctx, err
	}
	if tok != "" {
		pairs = append(pairs, "authorization", "Bearer "+tok)
	}
	if len(pairs) == 0 {
		return ctx, nil
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...), nil
}

func runTokenCommand(ctx context.Context, cmdStr string, defaultTTL, margin time.Duration) (string, time.Time, error) {
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(runCtx, "/bin/sh", "-c", cmdStr)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return "", time.Time{}, fmt.Errorf("kagent auth: token-cmd failed: %w: %s", err, msg)
		}
		return "", time.Time{}, fmt.Errorf("kagent auth: token-cmd failed: %w", err)
	}

	raw := strings.TrimSpace(stdout.String())
	if raw == "" {
		return "", time.Time{}, fmt.Errorf("kagent auth: token-cmd returned empty output")
	}

	// Support Kubernetes ExecCredential JSON transparently.
	if strings.HasPrefix(raw, "{") {
		var cred struct {
			Status struct {
				Token               string `json:"token"`
				ExpirationTimestamp string `json:"expirationTimestamp"`
			} `json:"status"`
		}
		if err := json.Unmarshal([]byte(raw), &cred); err == nil && strings.TrimSpace(cred.Status.Token) != "" {
			tok := strings.TrimSpace(cred.Status.Token)
			exp := time.Now().Add(defaultTTL)
			if cred.Status.ExpirationTimestamp != "" {
				if parsed, perr := time.Parse(time.RFC3339, cred.Status.ExpirationTimestamp); perr == nil {
					exp = parsed.Add(-margin)
				}
			} else if jwtExp, ok := parseJWTExpiry(tok); ok {
				exp = jwtExp.Add(-margin)
			}
			return tok, exp, nil
		}
	}

	// Plain bearer token on stdout (first non-empty line).
	tok := raw
	if idx := strings.IndexByte(tok, '\n'); idx >= 0 {
		tok = strings.TrimSpace(tok[:idx])
	}
	exp := time.Now().Add(defaultTTL)
	if jwtExp, ok := parseJWTExpiry(tok); ok {
		exp = jwtExp.Add(-margin)
	}
	return tok, exp, nil
}

func parseJWTExpiry(tok string) (time.Time, bool) {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp <= 0 {
		return time.Time{}, false
	}
	return time.Unix(claims.Exp, 0), true
}
