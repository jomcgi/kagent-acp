package kagent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestOIDCAutoFallbackFromDeviceToPKCEAndRefreshAndLogout(t *testing.T) {
	var srv *httptest.Server
	var gotVerifier string
	refreshCount := 0

	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                        srv.URL,
				"authorization_endpoint":        srv.URL + "/authorize",
				"token_endpoint":                srv.URL + "/token",
				"device_authorization_endpoint": srv.URL + "/device",
			})
		case "/device":
			// Simulate a provider (like factory-kubectl) that rejects device flow for this public client -> auto-fallback to PKCE.
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":             "invalid_client",
				"error_description": "device flow not enabled for client",
			})
		case "/token":
			_ = r.ParseForm()
			switch r.Form.Get("grant_type") {
			case "authorization_code":
				gotVerifier = r.Form.Get("code_verifier")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token":  "a.b.c",
					"refresh_token": "ref-1",
					"expires_in":    1, // immediately near expiry to trigger refresh next
				})
			case "refresh_token":
				refreshCount++
				_ = json.NewEncoder(w).Encode(map[string]any{
					"access_token":  "a.refreshed.c",
					"refresh_token": "ref-2",
					"expires_in":    3600,
				})
			default:
				http.Error(w, "bad grant", http.StatusBadRequest)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	storePath := filepath.Join(t.TempDir(), "tokens.json")
	oidc, err := NewOIDCAuthenticator(OIDCConfig{
		IssuerURL:      srv.URL,
		ClientID:       "test-client",
		Flow:           "auto",
		RedirectURI:    "http://127.0.0.1:0/callback",
		TokenStorePath: storePath,
	})
	if err != nil {
		t.Fatalf("NewOIDCAuthenticator: %v", err)
	}

	// Before sign-in, BearerToken must return ErrAuthRequired.
	if _, err := oidc.BearerToken(context.Background()); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired before sign-in, got %v", err)
	}

	// Sign in: prompt receives the PKCE auth URL; simulate browser redirect to loopback callback.
	err = oidc.SignIn(context.Background(), func(ctx context.Context, verifyURL, userCode string) error {
		if userCode != "" {
			t.Errorf("expected empty userCode for PKCE fallback, got %q", userCode)
		}
		if !strings.HasPrefix(verifyURL, srv.URL+"/authorize?") {
			t.Fatalf("unexpected auth URL: %s", verifyURL)
		}
		// Extract redirect_uri and state, then hit the loopback callback server asynchronously.
		go func() {
			resp, err := http.Get(strings.Replace(verifyURL, srv.URL+"/authorize", "", 1))
			_ = resp
			_ = err
		}()
		parsed, err := http.NewRequestWithContext(ctx, http.MethodGet, verifyURL, nil)
		if err != nil {
			return err
		}
		q := parsed.URL.Query()
		cb := q.Get("redirect_uri") + "?code=auth-code-123&state=" + q.Get("state")
		go func() {
			r, err := http.Get(cb)
			if err == nil && r != nil {
				r.Body.Close()
			}
		}()
		return nil
	})
	if err != nil {
		t.Fatalf("SignIn: %v", err)
	}
	if gotVerifier == "" {
		t.Fatalf("expected PKCE code_verifier to be sent")
	}

	// Reload from disk in a fresh authenticator -> expires_in=1 triggers refresh_token automatically.
	oidc2, err := NewOIDCAuthenticator(OIDCConfig{
		IssuerURL:      srv.URL,
		ClientID:       "test-client",
		TokenStorePath: storePath,
	})
	if err != nil {
		t.Fatalf("NewOIDCAuthenticator 2: %v", err)
	}
	tok, err := oidc2.BearerToken(context.Background())
	if err != nil {
		t.Fatalf("BearerToken after reload: %v", err)
	}
	if tok != "a.refreshed.c" || refreshCount != 1 {
		t.Fatalf("got tok=%q refreshCount=%d, want a.refreshed.c / 1", tok, refreshCount)
	}

	// Logout clears persisted tokens -> ErrAuthRequired again.
	if err := oidc2.Logout(); err != nil {
		t.Fatalf("Logout: %v", err)
	}
	if _, err := oidc2.BearerToken(context.Background()); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired after logout, got %v", err)
	}
}
