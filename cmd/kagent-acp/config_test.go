package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadFileConfigExplicit(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config.json")
	content := `{
  "url": "https://kagent.example.com",
  "oidc_issuer": "https://auth.example.com/o/kagent/",
  "oidc_client_id": "kagent-acp",
  "oidc_flow": "device",
  "namespace": "team-a",
  "headers": {"X-Custom": "1"}
}`
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	cfg, err := loadFileConfig(p)
	if err != nil {
		t.Fatalf("loadFileConfig: %v", err)
	}
	if cfg.URL != "https://kagent.example.com" {
		t.Fatalf("URL = %q", cfg.URL)
	}
	if cfg.OIDCIssuer != "https://auth.example.com/o/kagent/" {
		t.Fatalf("OIDCIssuer = %q", cfg.OIDCIssuer)
	}
	if cfg.OIDCClientID != "kagent-acp" || cfg.OIDCFlow != "device" {
		t.Fatalf("OIDC = %+v", cfg)
	}
	if cfg.Namespace != "team-a" || cfg.Headers["X-Custom"] != "1" {
		t.Fatalf("unexpected fields: %+v", cfg)
	}
}

func TestLoadFileConfigMissingExplicitErrors(t *testing.T) {
	_, err := loadFileConfig(filepath.Join(t.TempDir(), "does-not-exist.json"))
	if err == nil {
		t.Fatal("expected error for missing explicit config file")
	}
}
