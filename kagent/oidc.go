package kagent

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ErrAuthRequired indicates the caller must sign in (maps to ACP JSON-RPC error -32000).
var ErrAuthRequired = errors.New("kagent: authentication required")

// OIDCConfig configures native OIDC sign-in (Device Flow with PKCE fallback)
// and automatic refresh-token rotation stored locally per user.
type OIDCConfig struct {
	IssuerURL    string
	ClientID     string
	ClientSecret string
	Scopes       []string
	// Flow selects "auto" (device flow if supported, else PKCE), "device", or "pkce".
	Flow string
	// RedirectURI is the local loopback callback for PKCE (default: http://localhost:18000).
	RedirectURI string
	// UseIDToken prefers the OIDC id_token over access_token when sending Bearer auth.
	UseIDToken bool
	// TokenStorePath persists cached tokens (default: ~/.config/kagent-acp/tokens.json).
	TokenStorePath string
	HTTPClient     *http.Client
}

type oidcDiscovery struct {
	Issuer                      string   `json:"issuer"`
	AuthorizationEndpoint       string   `json:"authorization_endpoint"`
	TokenEndpoint               string   `json:"token_endpoint"`
	DeviceAuthorizationEndpoint string   `json:"device_authorization_endpoint"`
	GrantTypesSupported         []string `json:"grant_types_supported"`
}

type storedOIDCToken struct {
	AccessToken  string    `json:"access_token,omitempty"`
	IDToken      string    `json:"id_token,omitempty"`
	RefreshToken string    `json:"refresh_token,omitempty"`
	ExpiresAt    time.Time `json:"expires_at,omitempty"`
}

// OIDCPromptFunc presents a browser sign-in URL to the user (e.g. via ACP
// elicitation/create mode="url") and waits for the user to accept or decline.
type OIDCPromptFunc func(ctx context.Context, verifyURL, userCode string) error

// OIDCAuthenticator manages browser-based OIDC sign-in, token persistence,
// automatic refresh, and sign-out.
type OIDCAuthenticator struct {
	cfg        OIDCConfig
	httpClient *http.Client
	storePath  string

	mu        sync.Mutex
	discovery *oidcDiscovery
	token     *storedOIDCToken
}

// NewOIDCAuthenticator creates an OIDCAuthenticator from cfg.
func NewOIDCAuthenticator(cfg OIDCConfig) (*OIDCAuthenticator, error) {
	cfg.IssuerURL = strings.TrimRight(strings.TrimSpace(cfg.IssuerURL), "/")
	cfg.ClientID = strings.TrimSpace(cfg.ClientID)
	if cfg.IssuerURL == "" || cfg.ClientID == "" {
		return nil, errors.New("kagent oidc: issuer URL and client ID are required")
	}
	if len(cfg.Scopes) == 0 {
		cfg.Scopes = []string{"openid", "profile", "email", "offline_access"}
	}
	cfg.Flow = strings.ToLower(strings.TrimSpace(cfg.Flow))
	if cfg.Flow == "" {
		cfg.Flow = "auto"
	}
	if cfg.Flow != "auto" && cfg.Flow != "device" && cfg.Flow != "pkce" {
		return nil, fmt.Errorf("kagent oidc: unsupported flow %q (expected auto, device, or pkce)", cfg.Flow)
	}
	if strings.TrimSpace(cfg.RedirectURI) == "" {
		cfg.RedirectURI = "http://localhost:18000"
	}

	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 20 * time.Second}
	}

	storePath := strings.TrimSpace(cfg.TokenStorePath)
	if storePath == "" {
		if confDir, err := os.UserConfigDir(); err == nil && confDir != "" {
			storePath = filepath.Join(confDir, "kagent-acp", "tokens.json")
		}
	}

	a := &OIDCAuthenticator{
		cfg:        cfg,
		httpClient: hc,
		storePath:  storePath,
	}
	a.loadStoredToken()
	return a, nil
}

func (a *OIDCAuthenticator) storeKey() string {
	return a.cfg.IssuerURL + "|" + a.cfg.ClientID
}

// BearerToken returns a valid bearer token (auto-refreshing if needed), or
// ErrAuthRequired when the user has not signed in yet or their refresh token expired.
func (a *OIDCAuthenticator) BearerToken(ctx context.Context) (string, error) {
	a.mu.Lock()
	if a.token == nil {
		a.loadStoredTokenLocked()
	}
	tok := a.token
	a.mu.Unlock()

	if tok == nil {
		return "", ErrAuthRequired
	}

	bearer := a.selectBearer(tok)
	if bearer != "" && (tok.ExpiresAt.IsZero() || time.Now().Add(30*time.Second).Before(tok.ExpiresAt)) {
		return bearer, nil
	}

	if strings.TrimSpace(tok.RefreshToken) == "" {
		return "", ErrAuthRequired
	}

	refreshed, err := a.refresh(ctx, tok.RefreshToken)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrAuthRequired, err)
	}
	return a.selectBearer(refreshed), nil
}

// HasValidSession reports whether a non-expired or refreshable token is available.
func (a *OIDCAuthenticator) HasValidSession(ctx context.Context) bool {
	tok, err := a.BearerToken(ctx)
	return err == nil && tok != ""
}

// SignIn runs the interactive OIDC login flow (device flow or PKCE) and
// persists the resulting tokens for subsequent requests.
func (a *OIDCAuthenticator) SignIn(ctx context.Context, prompt OIDCPromptFunc) error {
	disc, err := a.discover(ctx)
	if err != nil {
		return err
	}

	switch a.cfg.Flow {
	case "device":
		if disc.DeviceAuthorizationEndpoint == "" {
			return errors.New("kagent oidc: issuer does not advertise a device_authorization_endpoint")
		}
		return a.signInDeviceFlow(ctx, disc, prompt)
	case "pkce":
		return a.signInPKCE(ctx, disc, prompt)
	default: // auto
		if disc.DeviceAuthorizationEndpoint != "" {
			err := a.signInDeviceFlow(ctx, disc, prompt)
			if err == nil {
				return nil
			}
			var fallbackErr *deviceFlowUnsupportedError
			if !errors.As(err, &fallbackErr) {
				return err
			}
		}
		return a.signInPKCE(ctx, disc, prompt)
	}
}

// Logout removes persisted OIDC credentials for this issuer/client.
func (a *OIDCAuthenticator) Logout() error {
	a.mu.Lock()
	a.token = nil
	a.mu.Unlock()
	return a.deleteStoredToken()
}

type deviceFlowUnsupportedError struct {
	reason string
}

func (e *deviceFlowUnsupportedError) Error() string { return e.reason }

func (a *OIDCAuthenticator) signInDeviceFlow(ctx context.Context, disc *oidcDiscovery, prompt OIDCPromptFunc) error {
	form := url.Values{}
	form.Set("client_id", a.cfg.ClientID)
	if a.cfg.ClientSecret != "" {
		form.Set("client_secret", a.cfg.ClientSecret)
	}
	form.Set("scope", strings.Join(a.cfg.Scopes, " "))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, disc.DeviceAuthorizationEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("kagent oidc: device authorization request: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode != http.StatusOK {
		var oauthErr struct {
			Error       string `json:"error"`
			Description string `json:"error_description"`
		}
		_ = json.Unmarshal(body, &oauthErr)
		if oauthErr.Error == "invalid_client" || oauthErr.Error == "unauthorized_client" || oauthErr.Error == "unsupported_grant_type" {
			return &deviceFlowUnsupportedError{reason: oauthErr.Error + ": " + oauthErr.Description}
		}
		return fmt.Errorf("kagent oidc: device authorization failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var dev struct {
		DeviceCode              string `json:"device_code"`
		UserCode                string `json:"user_code"`
		VerificationURI         string `json:"verification_uri"`
		VerificationURIComplete string `json:"verification_uri_complete"`
		ExpiresIn               int    `json:"expires_in"`
		Interval                int    `json:"interval"`
	}
	if err := json.Unmarshal(body, &dev); err != nil || dev.DeviceCode == "" {
		return fmt.Errorf("kagent oidc: decode device authorization response: %w", err)
	}

	verifyURL := strings.TrimSpace(dev.VerificationURIComplete)
	if verifyURL == "" {
		verifyURL = strings.TrimSpace(dev.VerificationURI)
	}
	if verifyURL == "" {
		return errors.New("kagent oidc: device response missing verification_uri")
	}

	if prompt != nil {
		if err := prompt(ctx, verifyURL, dev.UserCode); err != nil {
			return err
		}
	}

	interval := time.Duration(dev.Interval) * time.Second
	if interval < 2*time.Second {
		interval = 5 * time.Second
	}
	expiresIn := time.Duration(dev.ExpiresIn) * time.Second
	if expiresIn <= 0 {
		expiresIn = 5 * time.Minute
	}
	deadline := time.Now().Add(expiresIn)

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}

		pollForm := url.Values{}
		pollForm.Set("grant_type", "urn:ietf:params:oauth:grant-type:device_code")
		pollForm.Set("device_code", dev.DeviceCode)
		pollForm.Set("client_id", a.cfg.ClientID)
		if a.cfg.ClientSecret != "" {
			pollForm.Set("client_secret", a.cfg.ClientSecret)
		}

		tok, oauthErrCode, err := a.exchangeToken(ctx, disc.TokenEndpoint, pollForm)
		if err == nil && tok != nil {
			a.saveToken(tok)
			return nil
		}
		switch oauthErrCode {
		case "authorization_pending":
			continue
		case "slow_down":
			interval += 5 * time.Second
			continue
		default:
			return err
		}
	}
	return errors.New("kagent oidc: device sign-in timed out")
}

func (a *OIDCAuthenticator) signInPKCE(ctx context.Context, disc *oidcDiscovery, prompt OIDCPromptFunc) error {
	if disc.AuthorizationEndpoint == "" || disc.TokenEndpoint == "" {
		return errors.New("kagent oidc: issuer discovery missing authorization_endpoint or token_endpoint")
	}

	redirectURL, err := url.Parse(a.cfg.RedirectURI)
	if err != nil || redirectURL.Host == "" {
		return fmt.Errorf("kagent oidc: invalid redirect URI %q", a.cfg.RedirectURI)
	}

	listenAddr := redirectURL.Host
	if strings.HasPrefix(listenAddr, "localhost:") {
		listenAddr = "127.0.0.1:" + redirectURL.Port()
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("kagent oidc: listen on %s for callback: %w", listenAddr, err)
	}
	defer ln.Close()

	// If port 0 was requested, update redirectURI with the ephemeral port.
	effectiveRedirect := a.cfg.RedirectURI
	if redirectURL.Port() == "0" || redirectURL.Port() == "" {
		if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
			u := *redirectURL
			u.Host = fmt.Sprintf("%s:%d", redirectURL.Hostname(), tcpAddr.Port)
			effectiveRedirect = u.String()
		}
	}

	verifier, err := randomURLSafe(32)
	if err != nil {
		return err
	}
	sum := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])

	state, err := randomURLSafe(24)
	if err != nil {
		return err
	}

	type callbackResult struct {
		code string
		err  error
	}
	resCh := make(chan callbackResult, 1)
	callbackPath := redirectURL.Path
	if callbackPath == "" {
		callbackPath = "/"
	}

	mux := http.NewServeMux()
	mux.HandleFunc(callbackPath, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if errCode := q.Get("error"); errCode != "" {
			desc := q.Get("error_description")
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprintf(w, "<html><body><h2>Sign-in failed</h2><p>%s: %s</p></body></html>",
				html.EscapeString(errCode), html.EscapeString(desc))
			select {
			case resCh <- callbackResult{err: fmt.Errorf("kagent oidc: %s (%s)", errCode, desc)}:
			default:
			}
			return
		}
		if q.Get("state") != state {
			http.Error(w, "invalid OAuth state", http.StatusBadRequest)
			return
		}
		code := q.Get("code")
		if code == "" {
			http.Error(w, "missing authorization code", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, "<html><body style=\"font-family:system-ui;padding:2rem\"><h2>Signed in to kagent</h2><p>You can close this tab and return to your editor.</p></body></html>")
		select {
		case resCh <- callbackResult{code: code}:
		default:
		}
	})

	httpSrv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = httpSrv.Serve(ln) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	authURL, err := url.Parse(disc.AuthorizationEndpoint)
	if err != nil {
		return err
	}
	q := authURL.Query()
	q.Set("response_type", "code")
	q.Set("client_id", a.cfg.ClientID)
	q.Set("redirect_uri", effectiveRedirect)
	q.Set("scope", strings.Join(a.cfg.Scopes, " "))
	q.Set("state", state)
	q.Set("code_challenge", challenge)
	q.Set("code_challenge_method", "S256")
	authURL.RawQuery = q.Encode()

	if prompt != nil {
		if err := prompt(ctx, authURL.String(), ""); err != nil {
			return err
		}
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	select {
	case <-waitCtx.Done():
		return fmt.Errorf("kagent oidc: sign-in cancelled or timed out: %w", waitCtx.Err())
	case res := <-resCh:
		if res.err != nil {
			return res.err
		}
		form := url.Values{}
		form.Set("grant_type", "authorization_code")
		form.Set("client_id", a.cfg.ClientID)
		if a.cfg.ClientSecret != "" {
			form.Set("client_secret", a.cfg.ClientSecret)
		}
		form.Set("code", res.code)
		form.Set("redirect_uri", effectiveRedirect)
		form.Set("code_verifier", verifier)

		tok, _, err := a.exchangeToken(ctx, disc.TokenEndpoint, form)
		if err != nil {
			return err
		}
		a.saveToken(tok)
		return nil
	}
}

func (a *OIDCAuthenticator) refresh(ctx context.Context, refreshToken string) (*storedOIDCToken, error) {
	disc, err := a.discover(ctx)
	if err != nil {
		return nil, err
	}
	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("client_id", a.cfg.ClientID)
	if a.cfg.ClientSecret != "" {
		form.Set("client_secret", a.cfg.ClientSecret)
	}
	form.Set("refresh_token", refreshToken)

	tok, _, err := a.exchangeToken(ctx, disc.TokenEndpoint, form)
	if err != nil {
		return nil, err
	}
	if tok.RefreshToken == "" {
		tok.RefreshToken = refreshToken
	}
	a.saveToken(tok)
	return tok, nil
}

func (a *OIDCAuthenticator) exchangeToken(ctx context.Context, tokenEndpoint string, form url.Values) (*storedOIDCToken, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("kagent oidc: token request: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode != http.StatusOK {
		var oauthErr struct {
			Error       string `json:"error"`
			Description string `json:"error_description"`
		}
		_ = json.Unmarshal(body, &oauthErr)
		if oauthErr.Error != "" {
			return nil, oauthErr.Error, fmt.Errorf("kagent oidc: %s: %s", oauthErr.Error, oauthErr.Description)
		}
		return nil, "", fmt.Errorf("kagent oidc: token endpoint HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		AccessToken  string `json:"access_token"`
		IDToken      string `json:"id_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int    `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, "", fmt.Errorf("kagent oidc: decode token response: %w", err)
	}
	tok := &storedOIDCToken{
		AccessToken:  strings.TrimSpace(parsed.AccessToken),
		IDToken:      strings.TrimSpace(parsed.IDToken),
		RefreshToken: strings.TrimSpace(parsed.RefreshToken),
	}
	bearer := a.selectBearer(tok)
	if jwtExp, ok := parseJWTExpiry(bearer); ok {
		tok.ExpiresAt = jwtExp
	} else if parsed.ExpiresIn > 0 {
		tok.ExpiresAt = time.Now().Add(time.Duration(parsed.ExpiresIn) * time.Second)
	}
	return tok, "", nil
}

func (a *OIDCAuthenticator) discover(ctx context.Context) (*oidcDiscovery, error) {
	a.mu.Lock()
	if a.discovery != nil {
		d := a.discovery
		a.mu.Unlock()
		return d, nil
	}
	a.mu.Unlock()

	wellKnown := a.cfg.IssuerURL + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wellKnown, nil)
	if err != nil {
		return nil, err
	}
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("kagent oidc: discovery %s: %w", wellKnown, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("kagent oidc: discovery HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var disc oidcDiscovery
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&disc); err != nil {
		return nil, fmt.Errorf("kagent oidc: decode discovery: %w", err)
	}
	a.mu.Lock()
	a.discovery = &disc
	a.mu.Unlock()
	return &disc, nil
}

func (a *OIDCAuthenticator) selectBearer(tok *storedOIDCToken) string {
	if tok == nil {
		return ""
	}
	if a.cfg.UseIDToken {
		if tok.IDToken != "" {
			return tok.IDToken
		}
		return tok.AccessToken
	}
	if tok.AccessToken != "" {
		// Prefer JWT tokens (kagent trusted-proxy parses JWT claims); fall back to id_token if access_token is opaque.
		if strings.Count(tok.AccessToken, ".") == 2 || tok.IDToken == "" {
			return tok.AccessToken
		}
	}
	return tok.IDToken
}

func (a *OIDCAuthenticator) loadStoredToken() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.loadStoredTokenLocked()
}

func (a *OIDCAuthenticator) loadStoredTokenLocked() {
	if a.storePath == "" {
		return
	}
	raw, err := os.ReadFile(a.storePath)
	if err != nil {
		return
	}
	var all map[string]*storedOIDCToken
	if json.Unmarshal(raw, &all) == nil && all != nil {
		if tok := all[a.storeKey()]; tok != nil {
			a.token = tok
		}
	}
}

func (a *OIDCAuthenticator) saveToken(tok *storedOIDCToken) {
	a.mu.Lock()
	a.token = tok
	a.mu.Unlock()

	if a.storePath == "" {
		return
	}
	all := map[string]*storedOIDCToken{}
	if raw, err := os.ReadFile(a.storePath); err == nil {
		_ = json.Unmarshal(raw, &all)
	}
	all[a.storeKey()] = tok
	if err := os.MkdirAll(filepath.Dir(a.storePath), 0o700); err != nil {
		return
	}
	data, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return
	}
	tmp := a.storePath + ".tmp"
	if os.WriteFile(tmp, data, 0o600) == nil {
		_ = os.Rename(tmp, a.storePath)
	}
}

func (a *OIDCAuthenticator) deleteStoredToken() error {
	if a.storePath == "" {
		return nil
	}
	raw, err := os.ReadFile(a.storePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	all := map[string]*storedOIDCToken{}
	if err := json.Unmarshal(raw, &all); err != nil {
		return nil
	}
	delete(all, a.storeKey())
	data, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return err
	}
	tmp := a.storePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, a.storePath)
}

func randomURLSafe(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}
