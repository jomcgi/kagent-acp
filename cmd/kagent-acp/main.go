// Command kagent-acp exposes an upstream kagent controller as a standard
// Agent Client Protocol (ACP) stdio agent (compatible with T3 Code, Zed,
// JetBrains, and any ACP client), scoped strictly to the caller's identity.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/jomcgi/kagent-acp/acp"
	"github.com/jomcgi/kagent-acp/kagent"
)

var version = "0.2.0"

type headerSlice []string

func (h *headerSlice) String() string { return strings.Join(*h, ", ") }
func (h *headerSlice) Set(v string) error {
	*h = append(*h, v)
	return nil
}

func main() {
	var (
		configFlag         string
		urlFlag            string
		grpcURLFlag        string
		tokenFlag          string
		tokenFileFlag      string
		tokenCmdFlag       string
		oidcIssuerFlag     string
		oidcClientIDFlag   string
		oidcClientSecFlag  string
		oidcScopesFlag     string
		oidcFlowFlag       string
		oidcRedirectFlag   string
		oidcUseIDToken     bool
		oidcTokenStoreFlag string
		headerFlags        headerSlice
		namespaceFlag      string
		defaultAgentFlag   string
		allCreatorsFlag    bool
		caFileFlag         string
		insecureSkipVerify bool
		streamIdleFlag     time.Duration
		stateFileFlag      string
		setupFlag          bool
		showVersion        bool
	)

	fs := flag.NewFlagSet("kagent-acp", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.StringVar(&configFlag, "config", "", "Path to JSON config file (default: ~/.config/kagent-acp/config.json, env: KAGENT_CONFIG)")
	fs.StringVar(&urlFlag, "url", "", "kagent controller base URL, e.g. http://127.0.0.1:8083 or https://kagent.example.com (env: KAGENT_URL)")
	fs.StringVar(&grpcURLFlag, "grpc-url", "", "Optional separate kagent gRPC endpoint if split from --url (env: KAGENT_GRPC_URL)")
	fs.StringVar(&tokenFlag, "token", "", "Static bearer token for kagent auth (env: KAGENT_TOKEN)")
	fs.StringVar(&tokenFileFlag, "token-file", "", "Path to bearer token file for kagent auth (env: KAGENT_TOKEN_FILE)")
	fs.StringVar(&tokenCmdFlag, "token-cmd", "", "Shell command printing a bearer token or Kubernetes ExecCredential JSON (env: KAGENT_TOKEN_CMD)")
	fs.StringVar(&oidcIssuerFlag, "oidc-issuer", "", "OIDC issuer URL for native ACP browser sign-in (env: KAGENT_OIDC_ISSUER)")
	fs.StringVar(&oidcClientIDFlag, "oidc-client-id", "", "OIDC client ID for native ACP browser sign-in (env: KAGENT_OIDC_CLIENT_ID)")
	fs.StringVar(&oidcClientSecFlag, "oidc-client-secret", "", "Optional OIDC client secret for confidential clients (env: KAGENT_OIDC_CLIENT_SECRET)")
	fs.StringVar(&oidcScopesFlag, "oidc-scopes", "", "Space- or comma-separated OIDC scopes (default: 'openid profile email offline_access', env: KAGENT_OIDC_SCOPES)")
	fs.StringVar(&oidcFlowFlag, "oidc-flow", "", "OIDC sign-in flow: auto (device flow if supported, else PKCE), device, or pkce (default: auto, env: KAGENT_OIDC_FLOW)")
	fs.StringVar(&oidcRedirectFlag, "oidc-redirect-uri", "", "Local loopback redirect URI for PKCE sign-in (default: http://localhost:18000, env: KAGENT_OIDC_REDIRECT_URI)")
	fs.BoolVar(&oidcUseIDToken, "oidc-use-id-token", false, "Send OIDC id_token instead of access_token as Bearer credential")
	fs.StringVar(&oidcTokenStoreFlag, "oidc-token-store", "", "Path to persist OIDC tokens (default: ~/.config/kagent-acp/tokens.json)")
	fs.Var(&headerFlags, "header", "Repeatable 'Key: Value' header sent on HTTP/gRPC requests (e.g. trusted-proxy headers)")
	fs.StringVar(&namespaceFlag, "namespace", "", "Optional Kubernetes namespace filter for discovered kagent Agents (env: KAGENT_NAMESPACE)")
	fs.StringVar(&defaultAgentFlag, "default-agent", "", "Optional default kagent Agent (namespace/name) for new sessions (env: KAGENT_DEFAULT_AGENT)")
	fs.BoolVar(&allCreatorsFlag, "all-creators", false, "List sessions across other creators when permitted by kagent RBAC (default: false, only your identity)")
	fs.StringVar(&caFileFlag, "ca-file", "", "Optional PEM CA bundle for HTTPS/gRPC TLS (env: KAGENT_CA_FILE)")
	fs.BoolVar(&insecureSkipVerify, "insecure-skip-verify", false, "Skip TLS certificate verification (dev only)")
	fs.DurationVar(&streamIdleFlag, "stream-idle", 90*time.Second, "Idle timeout before reconnecting an A2A SSE task stream")
	fs.StringVar(&stateFileFlag, "state-file", "", "Optional local file persisting ACP draft-to-kagent session ID mappings (default: ~/.cache/kagent-acp/sessions.json)")
	fs.BoolVar(&setupFlag, "setup", false, "Run interactive setup wizard to write ~/.config/kagent-acp/config.json and exit")
	fs.BoolVar(&showVersion, "version", false, "Print version and exit")

	if err := fs.Parse(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		os.Exit(2)
	}

	if showVersion {
		fmt.Fprintf(os.Stdout, "kagent-acp %s\n", version)
		return
	}

	configPath := firstNonEmpty(configFlag, os.Getenv("KAGENT_CONFIG"))
	if setupFlag {
		if err := runSetupWizard(os.Stdin, os.Stdout, configPath); err != nil {
			fmt.Fprintf(os.Stderr, "kagent-acp: setup: %v\n", err)
			os.Exit(1)
		}
		return
	}

	fileCfg, err := loadFileConfig(configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kagent-acp: %v\n", err)
		os.Exit(2)
	}

	kagentURL := firstNonEmpty(urlFlag, os.Getenv("KAGENT_URL"), fileCfg.URL)

	var (
		backend    acp.Backend
		signInFlow acp.SignInFlow
	)
	if kagentURL == "" {
		backend = acp.UnconfiguredBackend{}
	} else {
		headers := make(map[string]string, len(fileCfg.Headers)+len(headerFlags))
		for k, v := range fileCfg.Headers {
			if k = strings.TrimSpace(k); k != "" {
				headers[k] = strings.TrimSpace(v)
			}
		}
		for _, raw := range headerFlags {
			k, v, ok := strings.Cut(raw, ":")
			k = strings.TrimSpace(k)
			v = strings.TrimSpace(v)
			if !ok || k == "" {
				fmt.Fprintf(os.Stderr, "kagent-acp: invalid --header %q (expected 'Key: Value')\n", raw)
				os.Exit(2)
			}
			headers[k] = v
		}

		var oidcAuth *kagent.OIDCAuthenticator
		oidcIssuer := firstNonEmpty(oidcIssuerFlag, os.Getenv("KAGENT_OIDC_ISSUER"), fileCfg.OIDCIssuer)
		oidcClientID := firstNonEmpty(oidcClientIDFlag, os.Getenv("KAGENT_OIDC_CLIENT_ID"), fileCfg.OIDCClientID)
		if oidcIssuer != "" || oidcClientID != "" {
			scopesRaw := firstNonEmpty(oidcScopesFlag, os.Getenv("KAGENT_OIDC_SCOPES"), fileCfg.OIDCScopes, "openid profile email offline_access")
			scopes := strings.Fields(strings.ReplaceAll(scopesRaw, ",", " "))
			oidcAuth, err = kagent.NewOIDCAuthenticator(kagent.OIDCConfig{
				IssuerURL:      oidcIssuer,
				ClientID:       oidcClientID,
				ClientSecret:   firstNonEmpty(oidcClientSecFlag, os.Getenv("KAGENT_OIDC_CLIENT_SECRET"), fileCfg.OIDCClientSecret),
				Scopes:         scopes,
				Flow:           firstNonEmpty(oidcFlowFlag, os.Getenv("KAGENT_OIDC_FLOW"), fileCfg.OIDCFlow, "auto"),
				RedirectURI:    firstNonEmpty(oidcRedirectFlag, os.Getenv("KAGENT_OIDC_REDIRECT_URI"), fileCfg.OIDCRedirectURI, "http://localhost:18000"),
				UseIDToken:     oidcUseIDToken || fileCfg.OIDCUseIDToken,
				TokenStorePath: firstNonEmpty(oidcTokenStoreFlag, os.Getenv("KAGENT_OIDC_TOKEN_STORE"), fileCfg.OIDCTokenStore),
			})
			if err != nil {
				fmt.Fprintf(os.Stderr, "kagent-acp: %v\n", err)
				os.Exit(2)
			}
		}

		auth := kagent.NewAuthProvider(kagent.AuthConfig{
			OIDC:      oidcAuth,
			Token:     firstNonEmpty(tokenFlag, os.Getenv("KAGENT_TOKEN"), fileCfg.Token),
			TokenFile: firstNonEmpty(tokenFileFlag, os.Getenv("KAGENT_TOKEN_FILE"), fileCfg.TokenFile),
			TokenCmd:  firstNonEmpty(tokenCmdFlag, os.Getenv("KAGENT_TOKEN_CMD"), fileCfg.TokenCmd),
			Headers:   headers,
		})

		client, err := kagent.NewClient(kagent.ClientConfig{
			URL:                kagentURL,
			GRPCURL:            firstNonEmpty(grpcURLFlag, os.Getenv("KAGENT_GRPC_URL"), fileCfg.GRPCURL),
			Auth:               auth,
			CAFile:             firstNonEmpty(caFileFlag, os.Getenv("KAGENT_CA_FILE"), fileCfg.CAFile),
			InsecureSkipVerify: insecureSkipVerify || fileCfg.InsecureSkipVerify,
			StreamIdle:         streamIdleFlag,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "kagent-acp: %v\n", err)
			os.Exit(1)
		}
		defer client.Close()

		backend = &acp.ClientBackend{Client: client}
		if oidcAuth != nil {
			signInFlow = oidcAuth
		}
	}

	stateFile := firstNonEmpty(stateFileFlag, fileCfg.StateFile)
	if stateFile == "" {
		if cacheDir, err := os.UserCacheDir(); err == nil && cacheDir != "" {
			stateFile = filepath.Join(cacheDir, "kagent-acp", "sessions.json")
		}
	}

	srv, err := acp.NewServer(acp.Config{
		Backend:      backend,
		SignIn:       signInFlow,
		Version:      version,
		Namespace:    firstNonEmpty(namespaceFlag, os.Getenv("KAGENT_NAMESPACE"), fileCfg.Namespace),
		DefaultAgent: firstNonEmpty(defaultAgentFlag, os.Getenv("KAGENT_DEFAULT_AGENT"), fileCfg.DefaultAgent),
		AllCreators:  allCreatorsFlag || fileCfg.AllCreators,
		StateFile:    stateFile,
		In:           os.Stdin,
		Out:          os.Stdout,
		Err:          os.Stderr,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "kagent-acp: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := srv.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(os.Stderr, "kagent-acp: %v\n", err)
		os.Exit(1)
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
