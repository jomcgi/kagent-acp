# kagent-acp

A lightweight, standalone [Agent Client Protocol (ACP)](https://agentclientprotocol.com) provider for [kagent](https://kagent.dev).

`kagent-acp` connects directly to an upstream kagent controller using **your own caller identity** — no custom cluster-side bridge or extra CRDs required. It works in any ACP client including **T3 Code**, **Zed**, and **JetBrains**.

## How it works

```
ACP Client (T3 Code / Zed / JetBrains)
  │  ACP JSON-RPC 2.0 over stdio
  ▼
kagent-acp (runs locally as your identity)
  ├── gRPC  kagent.api.v1.AgentService/ListAgents   → dynamic model picker (namespace/name)
  ├── gRPC  kagent.api.v1.SessionService/*          → your sessions (create/list/load/rename/revert/delete)
  └── HTTP  A2A v1.0 /agents/{namespace}/{name}     → streaming text, reasoning, tool calls, cancel, history
```

## Install

```bash
go install github.com/jomcgi/kagent-acp/cmd/kagent-acp@latest
```

## Quick start

### Option A: Native ACP Browser Sign-In (OIDC — recommended)

Configure `kagent-acp` with your OIDC issuer and client ID. T3 Code (or any ACP client supporting `authMethods` + `elicitation/create`) automatically shows a native **Sign in** and **Sign out** button — supporting both **OAuth 2.0 Device Flow** (works from mobile/remote browsers) and **PKCE (`authorization_code`)**, with automatic `refresh_token` rotation cached in `~/.config/kagent-acp/tokens.json`:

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
        "--url", "http://127.0.0.1:8083",
        "--oidc-issuer", "https://auth.example.com/application/o/kagent/",
        "--oidc-client-id", "kagent-acp"
      ]
    }
  }
}
```

### Option B: Token / `ExecCredential` command (e.g. `kubectl`)

```bash
kubectl -n kagent port-forward svc/kagent-controller 8083:8083

kagent-acp \
  --url http://127.0.0.1:8083 \
  --token-cmd "kubectl create token my-user -n my-namespace --audience=kagent-invocation"
```

### 3. Built-in slash commands

| Command | Action |
|---|---|
| `/agents` | List kagent agents visible to your identity |
| `/sessions` | List your kagent sessions |
| `/status` | Show current kagent session ID, agent, and runtime state |
| `/rename <title>` | Rename the current kagent session |
| `/revert` | Revert a crashed kagent session to its last snapshot |
| `/delete [--force]` | Delete the current kagent session |

## Flags & environment variables

| Flag | Env var | Description |
|---|---|---|
| `--url` | `KAGENT_URL` | kagent controller base URL (`http://` or `https://`) |
| `--grpc-url` | `KAGENT_GRPC_URL` | Optional separate gRPC endpoint if split from `--url` |
| `--token` | `KAGENT_TOKEN` | Static bearer token |
| `--token-file` | `KAGENT_TOKEN_FILE` | Path to bearer token file (auto-reloads on rotation) |
| `--token-cmd` | `KAGENT_TOKEN_CMD` | Shell command printing a bearer token or `ExecCredential` JSON |
| `--header` | — | Repeatable `Key: Value` header (e.g. trusted-proxy setups) |
| `--namespace` | `KAGENT_NAMESPACE` | Optional namespace filter for discovered agents |
| `--default-agent` | `KAGENT_DEFAULT_AGENT` | Default `namespace/name` agent for new sessions |
| `--all-creators` | — | List sessions across other creators when authorized by kagent RBAC (default: `false`) |
| `--ca-file` | `KAGENT_CA_FILE` | Optional PEM CA bundle for TLS |
| `--insecure-skip-verify` | — | Skip TLS certificate verification (dev only) |
