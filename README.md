# kagent-acp

A lightweight, standalone [Agent Client Protocol (ACP)](https://agentclientprotocol.com) provider for [kagent](https://kagent.dev).

`kagent-acp` connects any ACP client (**T3 Code**, **Zed**, **JetBrains**, etc.) directly to an upstream kagent controller using **your own caller identity** — no custom cluster-side bridge or extra CRDs required.

## How it works

```
ACP Client (T3 Code / Zed / JetBrains)
  │  ACP JSON-RPC 2.0 over stdio
  ▼
kagent-acp (runs locally as your identity)
  ├── OIDC   Device Flow / PKCE                     → native ACP Sign in / Sign out
  ├── gRPC   kagent.api.v1.AgentService/ListAgents  → dynamic model picker (namespace/name)
  ├── gRPC   kagent.api.v1.SessionService/*         → your sessions (create/list/load/rename/revert/delete)
  └── HTTP   A2A v1.0 /agents/{namespace}/{name}    → streaming text, reasoning, tool calls, cancel, history
```

## Install

### Download a release binary

Grab the prebuilt archive for macOS, Linux, or Windows from [GitHub Releases](https://github.com/jomcgi/kagent-acp/releases).

### Or install with Go

```bash
go install github.com/jomcgi/kagent-acp/cmd/kagent-acp@latest
```

## Quick start

### 1. Interactive setup or config file (`~/.config/kagent-acp/config.json`)

Run the guided setup wizard once (also invoked automatically via ACP Terminal Auth when installed from the ACP Registry):

```bash
kagent-acp --setup
```

Or write `~/.config/kagent-acp/config.json` directly (precedence: CLI flags > environment variables > `config.json`):

```json
{
  "url": "https://kagent.example.com",
  "oidc_issuer": "https://auth.example.com/application/o/kagent/",
  "oidc_client_id": "kagent-acp",
  "oidc_flow": "auto"
}
```

### 2. Native ACP browser sign-in (OIDC — recommended)

Configure `kagent-acp` with your OIDC issuer and client ID. T3 Code (or any ACP client supporting `authMethods` + `elicitation/create` URL mode) automatically shows native **Sign in** and **Sign out** buttons:

- **OAuth 2.0 Device Authorization Grant** (`--oidc-flow device`, or `auto` when advertised by the issuer) — works from mobile and remote browsers without a loopback callback.
- **Authorization Code + PKCE** (`--oidc-flow pkce`, or `auto` fallback) — opens a local loopback callback for desktop browsers.
- **Automatic token rotation** — persists access/refresh tokens in `~/.config/kagent-acp/tokens.json` (`0600`) and refreshes expired tokens transparently.

Example T3 Code provider config:

```json
{
  "acpRegistry_kagent": {
    "driver": "acpRegistry",
    "displayName": "kagent",
    "enabled": true,
    "config": {
      "source": "local",
      "commandPath": "/path/to/kagent-acp",
      "commandArgs": [
        "--url", "https://kagent.example.com",
        "--oidc-issuer", "https://auth.example.com/application/o/kagent/",
        "--oidc-client-id", "kagent-acp",
        "--oidc-flow", "device"
      ]
    }
  }
}
```

Example Zed `settings.json`:

```json
{
  "agent_servers": {
    "kagent": {
      "command": "/path/to/kagent-acp"
    }
  }
}
```

### 3. Local dev with `kubectl` (no OIDC setup)

```bash
kubectl -n kagent port-forward svc/kagent-controller 8083:8083

kagent-acp \
  --url http://127.0.0.1:8083 \
  --token-cmd "kubectl create token my-user -n my-namespace --audience=kagent-invocation"
```

`--token-cmd` accepts either a raw bearer token on stdout or Kubernetes `ExecCredential` JSON.

## Built-in slash commands

| Command | Action |
|---|---|
| `/agents` | List kagent agents visible to your identity |
| `/sessions` | List your kagent sessions |
| `/status` | Show current kagent session ID, agent, and runtime state |
| `/rename <title>` | Rename the current kagent session |
| `/revert` | Revert a crashed kagent session to its last snapshot |
| `/delete [--force]` | Delete the current kagent session |

## Flags, environment variables & config keys

| Flag | Env var | `config.json` key | Description |
|---|---|---|---|
| `--config` | `KAGENT_CONFIG` | — | Path to JSON config file (default: `~/.config/kagent-acp/config.json`) |
| `--url` | `KAGENT_URL` | `url` | kagent controller base URL (`http://` or `https://`) |
| `--grpc-url` | `KAGENT_GRPC_URL` | `grpc_url` | Optional separate gRPC endpoint if split from `--url` |
| `--oidc-issuer` | `KAGENT_OIDC_ISSUER` | `oidc_issuer` | OIDC issuer URL for native ACP browser sign-in |
| `--oidc-client-id` | `KAGENT_OIDC_CLIENT_ID` | `oidc_client_id` | OIDC client ID |
| `--oidc-client-secret` | `KAGENT_OIDC_CLIENT_SECRET` | `oidc_client_secret` | Optional client secret for confidential OIDC clients |
| `--oidc-scopes` | `KAGENT_OIDC_SCOPES` | `oidc_scopes` | OIDC scopes (default: `openid profile email offline_access`) |
| `--oidc-flow` | `KAGENT_OIDC_FLOW` | `oidc_flow` | `auto` (device if supported, else PKCE), `device`, or `pkce` |
| `--oidc-redirect-uri` | `KAGENT_OIDC_REDIRECT_URI` | `oidc_redirect_uri` | Loopback redirect URI for PKCE (default: `http://localhost:18000`) |
| `--oidc-use-id-token` | — | `oidc_use_id_token` | Send OIDC `id_token` instead of `access_token` as Bearer token |
| `--oidc-token-store` | `KAGENT_OIDC_TOKEN_STORE` | `oidc_token_store` | Token cache path (default: `~/.config/kagent-acp/tokens.json`) |
| `--token` | `KAGENT_TOKEN` | `token` | Static bearer token |
| `--token-file` | `KAGENT_TOKEN_FILE` | `token_file` | Path to bearer token file (auto-reloads on rotation) |
| `--token-cmd` | `KAGENT_TOKEN_CMD` | `token_cmd` | Shell command printing a bearer token or `ExecCredential` JSON |
| `--header` | — | `headers` | Repeatable `Key: Value` header (e.g. trusted-proxy setups) |
| `--namespace` | `KAGENT_NAMESPACE` | `namespace` | Optional namespace filter for discovered agents |
| `--default-agent` | `KAGENT_DEFAULT_AGENT` | `default_agent` | Default `namespace/name` agent for new sessions |
| `--all-creators` | — | `all_creators` | List sessions across other creators when authorized by kagent RBAC (default: `false`) |
| `--ca-file` | `KAGENT_CA_FILE` | `ca_file` | Optional PEM CA bundle for TLS |
| `--insecure-skip-verify` | — | `insecure_skip_verify` | Skip TLS certificate verification (dev only) |
| `--stream-idle` | — | — | Idle timeout before reconnecting an A2A SSE task stream (default: `90s`) |
| `--state-file` | — | `state_file` | Local ACP-to-kagent session ID map (default: `~/.cache/kagent-acp/sessions.json`) |
| `--version` | — | — | Print version and exit |

## License

Apache-2.0 — see [LICENSE](LICENSE).
