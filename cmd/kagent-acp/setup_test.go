package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunSetupWizardOIDC(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "kagent-acp", "config.json")
	input := strings.Join([]string{
		"https://kagent.example.com",
		"1",
		"https://auth.example.com/o/kagent/",
		"kagent-acp",
		"device",
		"team-a",
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := runSetupWizard(strings.NewReader(input), &out, cfgPath); err != nil {
		t.Fatalf("runSetupWizard: %v", err)
	}

	cfg, err := loadFileConfig(cfgPath)
	if err != nil {
		t.Fatalf("loadFileConfig: %v", err)
	}
	if cfg.URL != "https://kagent.example.com" {
		t.Fatalf("URL = %q", cfg.URL)
	}
	if cfg.OIDCIssuer != "https://auth.example.com/o/kagent/" || cfg.OIDCClientID != "kagent-acp" || cfg.OIDCFlow != "device" {
		t.Fatalf("unexpected OIDC config: %+v", cfg)
	}
	if cfg.Namespace != "team-a" {
		t.Fatalf("Namespace = %q", cfg.Namespace)
	}
}
