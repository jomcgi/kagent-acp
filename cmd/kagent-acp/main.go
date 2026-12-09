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

var version = "0.1.0"

type headerSlice []string

func (h *headerSlice) String() string { return strings.Join(*h, ", ") }
func (h *headerSlice) Set(v string) error {
	*h = append(*h, v)
	return nil
}

func main() {
	var (
		urlFlag            string
		grpcURLFlag        string
		tokenFlag          string
		tokenFileFlag      string
		tokenCmdFlag       string
		headerFlags        headerSlice
		namespaceFlag      string
		defaultAgentFlag   string
		allCreatorsFlag    bool
		caFileFlag         string
		insecureSkipVerify bool
		streamIdleFlag     time.Duration
		stateFileFlag      string
		showVersion        bool
	)

	fs := flag.NewFlagSet("kagent-acp", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.StringVar(&urlFlag, "url", "", "kagent controller base URL, e.g. http://127.0.0.1:8083 or https://kagent.example.com (env: KAGENT_URL)")
	fs.StringVar(&grpcURLFlag, "grpc-url", "", "Optional separate kagent gRPC endpoint if split from --url (env: KAGENT_GRPC_URL)")
	fs.StringVar(&tokenFlag, "token", "", "Static bearer token for kagent auth (env: KAGENT_TOKEN)")
	fs.StringVar(&tokenFileFlag, "token-file", "", "Path to bearer token file for kagent auth (env: KAGENT_TOKEN_FILE)")
	fs.StringVar(&tokenCmdFlag, "token-cmd", "", "Shell command printing a bearer token or Kubernetes ExecCredential JSON (env: KAGENT_TOKEN_CMD)")
	fs.Var(&headerFlags, "header", "Repeatable 'Key: Value' header sent on HTTP/gRPC requests (e.g. trusted-proxy headers)")
	fs.StringVar(&namespaceFlag, "namespace", "", "Optional Kubernetes namespace filter for discovered kagent Agents (env: KAGENT_NAMESPACE)")
	fs.StringVar(&defaultAgentFlag, "default-agent", "", "Optional default kagent Agent (namespace/name) for new sessions (env: KAGENT_DEFAULT_AGENT)")
	fs.BoolVar(&allCreatorsFlag, "all-creators", false, "List sessions across other creators when permitted by kagent RBAC (default: false, only your identity)")
	fs.StringVar(&caFileFlag, "ca-file", "", "Optional PEM CA bundle for HTTPS/gRPC TLS (env: KAGENT_CA_FILE)")
	fs.BoolVar(&insecureSkipVerify, "insecure-skip-verify", false, "Skip TLS certificate verification (dev only)")
	fs.DurationVar(&streamIdleFlag, "stream-idle", 90*time.Second, "Idle timeout before reconnecting an A2A SSE task stream")
	fs.StringVar(&stateFileFlag, "state-file", "", "Optional local file persisting ACP draft-to-kagent session ID mappings (default: ~/.cache/kagent-acp/sessions.json)")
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

	kagentURL := firstNonEmpty(urlFlag, os.Getenv("KAGENT_URL"))
	if kagentURL == "" {
		fmt.Fprintln(os.Stderr, "kagent-acp: --url (or KAGENT_URL) is required")
		os.Exit(2)
	}

	headers := make(map[string]string, len(headerFlags))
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

	auth := kagent.NewAuthProvider(kagent.AuthConfig{
		Token:     firstNonEmpty(tokenFlag, os.Getenv("KAGENT_TOKEN")),
		TokenFile: firstNonEmpty(tokenFileFlag, os.Getenv("KAGENT_TOKEN_FILE")),
		TokenCmd:  firstNonEmpty(tokenCmdFlag, os.Getenv("KAGENT_TOKEN_CMD")),
		Headers:   headers,
	})

	client, err := kagent.NewClient(kagent.ClientConfig{
		URL:                kagentURL,
		GRPCURL:            firstNonEmpty(grpcURLFlag, os.Getenv("KAGENT_GRPC_URL")),
		Auth:               auth,
		CAFile:             firstNonEmpty(caFileFlag, os.Getenv("KAGENT_CA_FILE")),
		InsecureSkipVerify: insecureSkipVerify,
		StreamIdle:         streamIdleFlag,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "kagent-acp: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	stateFile := strings.TrimSpace(stateFileFlag)
	if stateFile == "" {
		if cacheDir, err := os.UserCacheDir(); err == nil && cacheDir != "" {
			stateFile = filepath.Join(cacheDir, "kagent-acp", "sessions.json")
		}
	}

	srv, err := acp.NewServer(acp.Config{
		Backend:      &acp.ClientBackend{Client: client},
		Version:      version,
		Namespace:    firstNonEmpty(namespaceFlag, os.Getenv("KAGENT_NAMESPACE")),
		DefaultAgent: firstNonEmpty(defaultAgentFlag, os.Getenv("KAGENT_DEFAULT_AGENT")),
		AllCreators:  allCreatorsFlag,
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
