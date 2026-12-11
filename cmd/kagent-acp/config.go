package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// FileConfig is the optional JSON configuration loaded from --config,
// KAGENT_CONFIG, or ~/.config/kagent-acp/config.json.
// CLI flags take precedence over environment variables, which take precedence
// over values in FileConfig.
type FileConfig struct {
	URL                string            `json:"url,omitempty"`
	GRPCURL            string            `json:"grpc_url,omitempty"`
	Token              string            `json:"token,omitempty"`
	TokenFile          string            `json:"token_file,omitempty"`
	TokenCmd           string            `json:"token_cmd,omitempty"`
	OIDCIssuer         string            `json:"oidc_issuer,omitempty"`
	OIDCClientID       string            `json:"oidc_client_id,omitempty"`
	OIDCClientSecret   string            `json:"oidc_client_secret,omitempty"`
	OIDCScopes         string            `json:"oidc_scopes,omitempty"`
	OIDCFlow           string            `json:"oidc_flow,omitempty"`
	OIDCRedirectURI    string            `json:"oidc_redirect_uri,omitempty"`
	OIDCUseIDToken     bool              `json:"oidc_use_id_token,omitempty"`
	OIDCTokenStore     string            `json:"oidc_token_store,omitempty"`
	Headers            map[string]string `json:"headers,omitempty"`
	Namespace          string            `json:"namespace,omitempty"`
	DefaultAgent       string            `json:"default_agent,omitempty"`
	AllCreators        bool              `json:"all_creators,omitempty"`
	CAFile             string            `json:"ca_file,omitempty"`
	InsecureSkipVerify bool              `json:"insecure_skip_verify,omitempty"`
	StateFile          string            `json:"state_file,omitempty"`
}

func defaultConfigPath() string {
	dir, err := os.UserConfigDir()
	if err != nil || dir == "" {
		return ""
	}
	return filepath.Join(dir, "kagent-acp", "config.json")
}

// loadFileConfig reads JSON config from explicitPath (must exist if non-empty),
// or silently ignores a missing default config file when explicitPath is empty.
func loadFileConfig(explicitPath string) (FileConfig, error) {
	path := strings.TrimSpace(explicitPath)
	mustExist := path != ""
	if path == "" {
		path = defaultConfigPath()
		if path == "" {
			return FileConfig{}, nil
		}
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !mustExist {
			return FileConfig{}, nil
		}
		return FileConfig{}, fmt.Errorf("read config %s: %w", path, err)
	}

	var cfg FileConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return FileConfig{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	return cfg, nil
}
