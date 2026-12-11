package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// runSetupWizard interactively configures kagent-acp and writes config.json.
func runSetupWizard(in io.Reader, out io.Writer, explicitPath string) error {
	targetPath := strings.TrimSpace(explicitPath)
	if targetPath == "" {
		targetPath = defaultConfigPath()
	}
	if targetPath == "" {
		return fmt.Errorf("cannot determine config path (pass --config)")
	}

	existing, _ := loadFileConfig(explicitPath)
	r := bufio.NewReader(in)

	ask := func(prompt, def string) (string, error) {
		if def != "" {
			fmt.Fprintf(out, "%s [%s]: ", prompt, def)
		} else {
			fmt.Fprintf(out, "%s: ", prompt)
		}
		line, err := r.ReadString('\n')
		if err != nil && len(line) == 0 {
			return "", err
		}
		val := strings.TrimSpace(line)
		if val == "" {
			return def, nil
		}
		return val, nil
	}

	fmt.Fprintln(out, "kagent-acp setup")
	fmt.Fprintln(out, "----------------")

	defaultURL := existing.URL
	if defaultURL == "" {
		defaultURL = "http://127.0.0.1:8083"
	}
	controllerURL, err := ask("kagent controller URL", defaultURL)
	if err != nil {
		return err
	}
	if controllerURL == "" {
		return fmt.Errorf("controller URL is required")
	}

	cfg := existing
	cfg.URL = controllerURL

	fmt.Fprintln(out, "\nAuthentication method:")
	fmt.Fprintln(out, "  1) OIDC browser sign-in (recommended; Device Flow / PKCE)")
	fmt.Fprintln(out, "  2) Token command (e.g. kubectl create token ...)")
	fmt.Fprintln(out, "  3) Token file (rotating bearer token)")
	fmt.Fprintln(out, "  4) None (local port-forward / unauthenticated dev)")

	defaultChoice := "1"
	switch {
	case existing.TokenCmd != "" && existing.OIDCIssuer == "":
		defaultChoice = "2"
	case existing.TokenFile != "" && existing.OIDCIssuer == "":
		defaultChoice = "3"
	}
	choice, err := ask("Select auth method (1-4)", defaultChoice)
	if err != nil {
		return err
	}

	// Clear mutually exclusive auth settings before applying the new choice.
	cfg.OIDCIssuer = ""
	cfg.OIDCClientID = ""
	cfg.OIDCFlow = ""
	cfg.TokenCmd = ""
	cfg.TokenFile = ""
	cfg.Token = ""

	switch choice {
	case "1":
		issuer, err := ask("OIDC issuer URL", existing.OIDCIssuer)
		if err != nil {
			return err
		}
		clientID, err := ask("OIDC client ID", existing.OIDCClientID)
		if err != nil {
			return err
		}
		flowDef := existing.OIDCFlow
		if flowDef == "" {
			flowDef = "auto"
		}
		flow, err := ask("OIDC flow (auto, device, pkce)", flowDef)
		if err != nil {
			return err
		}
		cfg.OIDCIssuer = issuer
		cfg.OIDCClientID = clientID
		cfg.OIDCFlow = flow
	case "2":
		cmd, err := ask("Token command", existing.TokenCmd)
		if err != nil {
			return err
		}
		cfg.TokenCmd = cmd
	case "3":
		tf, err := ask("Token file path", existing.TokenFile)
		if err != nil {
			return err
		}
		cfg.TokenFile = tf
	case "4":
		// No auth credentials stored.
	default:
		return fmt.Errorf("invalid auth choice %q (expected 1-4)", choice)
	}

	ns, err := ask("Optional namespace filter (blank for all)", existing.Namespace)
	if err != nil {
		return err
	}
	cfg.Namespace = ns

	if err := saveFileConfig(targetPath, cfg); err != nil {
		return err
	}
	fmt.Fprintf(out, "\nSaved configuration to %s\n", targetPath)
	return nil
}

func saveFileConfig(path string, cfg FileConfig) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("encode config: %w", err)
	}
	data = append(data, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("save config: %w", err)
	}
	return nil
}
