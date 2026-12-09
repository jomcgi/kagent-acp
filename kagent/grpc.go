package kagent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// RuntimeState mirrors kagent.api.v1.RuntimeState.
const (
	RuntimeUnspecified = 0
	RuntimeCreating    = 1
	RuntimeReady       = 2
	RuntimeSuspended   = 3
	RuntimeFailed      = 4
	RuntimeDeleting    = 5
	RuntimeDeleted     = 6
)

// RuntimeOperation mirrors kagent.api.v1.RuntimeOperation.
const (
	OperationUnspecified = 0
	OperationCreate      = 1
	OperationSuspend     = 2
	OperationResume      = 3
	OperationDelete      = 4
	OperationNone        = 5
	OperationRevert      = 6
)

// RuntimeStateName returns a human-readable label for a kagent RuntimeState.
func RuntimeStateName(state int) string {
	switch state {
	case RuntimeCreating:
		return "CREATING"
	case RuntimeReady:
		return "READY"
	case RuntimeSuspended:
		return "SUSPENDED"
	case RuntimeFailed:
		return "FAILED"
	case RuntimeDeleting:
		return "DELETING"
	case RuntimeDeleted:
		return "DELETED"
	default:
		return "UNKNOWN"
	}
}

// Sentinel errors returned by Client methods.
var (
	ErrSessionNotFound      = errors.New("kagent: session not found")
	ErrSessionUnrecoverable = errors.New("kagent: session unrecoverable")
	ErrUnauthorized         = errors.New("kagent: unauthorized")
	ErrPermissionDenied     = errors.New("kagent: permission denied")
)

// AgentRef uniquely names a kagent Agent (namespace/name).
type AgentRef struct {
	Namespace string
	Name      string
}

// ID returns "namespace/name".
func (r AgentRef) ID() string {
	if r.Namespace == "" {
		return r.Name
	}
	return r.Namespace + "/" + r.Name
}

// ParseAgentRef parses "namespace/name".
func ParseAgentRef(id string) (AgentRef, bool) {
	ns, name, ok := strings.Cut(strings.TrimSpace(id), "/")
	ns = strings.TrimSpace(ns)
	name = strings.TrimSpace(name)
	if !ok || ns == "" || name == "" || strings.Contains(name, "/") {
		return AgentRef{}, false
	}
	return AgentRef{Namespace: ns, Name: name}, true
}

// Agent describes a kagent Agent returned by AgentService/ListAgents.
type Agent struct {
	Ref         AgentRef
	Description string
	Ready       bool
}

// Session mirrors the fields of kagent.api.v1.Session needed by ACP.
type Session struct {
	ID               string
	Creator          string
	Agent            AgentRef
	PreparedRevision string
	State            int
	Operation        int
	FailureReason    string
	FailureMessage   string
	Name             string
	ContextID        string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// ListSessionsOptions controls SessionService/ListSessions.
type ListSessionsOptions struct {
	// AllCreators includes sessions from other users when permitted by kagent RBAC.
	// Defaults to false (strictly the caller's own identity).
	AllCreators bool
	// Agent optionally filters sessions to one Agent.
	Agent AgentRef
	// Limit bounds each page (0 uses kagent default, max 100).
	Limit int
}

// ClientConfig configures a direct kagent client (gRPC + A2A HTTP).
type ClientConfig struct {
	// URL is the kagent controller base URL (e.g. http://127.0.0.1:8083 or https://kagent.example.com).
	URL string
	// GRPCURL optionally overrides the gRPC endpoint when split from HTTP URL.
	GRPCURL string
	// Auth supplies caller credentials.
	Auth *AuthProvider
	// CAFile optionally trusts a custom PEM CA bundle for HTTPS/gRPC TLS.
	CAFile string
	// InsecureSkipVerify disables TLS certificate verification when true.
	InsecureSkipVerify bool
	// StreamIdle bounds silence on an A2A SSE task stream before reconnect.
	StreamIdle time.Duration
}

// Client speaks directly to kagent's gRPC API (AgentService, SessionService)
// and A2A v1.0 HTTP/SSE gateway as the caller's identity.
type Client struct {
	baseURL string
	auth    *AuthProvider
	conn    *grpc.ClientConn
	a2a     *A2A
}

// NewClient constructs a Client connected to a kagent controller.
func NewClient(cfg ClientConfig) (*Client, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("kagent: controller URL is required")
	}
	parsedHTTP, err := url.Parse(baseURL)
	if err != nil || (parsedHTTP.Scheme != "http" && parsedHTTP.Scheme != "https") || parsedHTTP.Host == "" {
		return nil, fmt.Errorf("kagent: invalid URL %q (expected http:// or https://)", baseURL)
	}

	tlsCfg, err := buildTLSConfig(cfg.CAFile, cfg.InsecureSkipVerify)
	if err != nil {
		return nil, err
	}

	grpcRaw := strings.TrimSpace(cfg.GRPCURL)
	if grpcRaw == "" {
		grpcRaw = baseURL
	}
	grpcTarget, useTLS, err := parseGRPCTarget(grpcRaw)
	if err != nil {
		return nil, err
	}

	var dialOpt grpc.DialOption
	if useTLS {
		tc := tlsCfg
		if tc == nil {
			tc = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		dialOpt = grpc.WithTransportCredentials(credentials.NewTLS(tc))
	} else {
		dialOpt = grpc.WithTransportCredentials(insecure.NewCredentials())
	}

	conn, err := grpc.NewClient(grpcTarget, dialOpt)
	if err != nil {
		return nil, fmt.Errorf("kagent: dial gRPC %s: %w", grpcTarget, err)
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if tlsCfg != nil {
		transport.TLSClientConfig = tlsCfg
	}

	a2aClient := &A2A{
		BaseURL:    baseURL,
		Auth:       cfg.Auth,
		Transport:  transport,
		StreamIdle: cfg.StreamIdle,
	}

	return &Client{
		baseURL: baseURL,
		auth:    cfg.Auth,
		conn:    conn,
		a2a:     a2aClient,
	}, nil
}

// Close releases the underlying gRPC connection.
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// A2A returns the underlying A2A v1.0 client.
func (c *Client) A2A() *A2A { return c.a2a }

// ListAgents enumerates kagent Agents visible to the caller (all namespaces when namespace == "").
func (c *Client) ListAgents(ctx context.Context, namespace string) ([]Agent, error) {
	var (
		out       []Agent
		pageToken string
	)
	for page := 0; page < 20; page++ {
		req := encodeListAgentsRequest(strings.TrimSpace(namespace), 100, pageToken)
		resp, err := c.invokeGRPC(ctx, "/kagent.api.v1.AgentService/ListAgents", req)
		if err != nil {
			return nil, err
		}
		agents, next, err := decodeListAgentsResponse(resp)
		if err != nil {
			return nil, err
		}
		out = append(out, agents...)
		if next == "" {
			break
		}
		pageToken = next
	}
	return out, nil
}

// CreateSession creates a new kagent session for agent owned by the caller.
func (c *Client) CreateSession(ctx context.Context, agent AgentRef, requestID, name string) (*Session, error) {
	req := encodeCreateSessionRequest(agent, requestID, name)
	resp, err := c.invokeGRPC(ctx, "/kagent.api.v1.SessionService/CreateSession", req)
	if err != nil {
		return nil, err
	}
	return decodeSessionEnvelope(resp)
}

// GetSession fetches one session by ID.
func (c *Client) GetSession(ctx context.Context, sessionID string) (*Session, error) {
	req := appendStringField(nil, 1, sessionID)
	resp, err := c.invokeGRPC(ctx, "/kagent.api.v1.SessionService/GetSession", req)
	if err != nil {
		return nil, err
	}
	return decodeSessionEnvelope(resp)
}

// ListSessions lists sessions owned by the caller (or all creators when opts.AllCreators is true).
func (c *Client) ListSessions(ctx context.Context, opts ListSessionsOptions) ([]*Session, error) {
	limit := opts.Limit
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	var (
		out       []*Session
		pageToken string
	)
	for page := 0; page < 20; page++ {
		req := encodeListSessionsRequest(opts.AllCreators, opts.Agent, limit, pageToken)
		resp, err := c.invokeGRPC(ctx, "/kagent.api.v1.SessionService/ListSessions", req)
		if err != nil {
			return nil, err
		}
		sessions, next, err := decodeListSessionsResponse(resp)
		if err != nil {
			return nil, err
		}
		out = append(out, sessions...)
		if next == "" {
			break
		}
		pageToken = next
	}
	return out, nil
}

// UpdateSessionName renames a session.
func (c *Client) UpdateSessionName(ctx context.Context, sessionID, name string) (*Session, error) {
	var req []byte
	req = appendStringField(req, 1, sessionID)
	req = appendStringField(req, 2, name)
	resp, err := c.invokeGRPC(ctx, "/kagent.api.v1.SessionService/UpdateSessionName", req)
	if err != nil {
		return nil, err
	}
	return decodeSessionEnvelope(resp)
}

// RevertSession restores a crashed session runtime to its last durable snapshot.
func (c *Client) RevertSession(ctx context.Context, sessionID string) (*Session, error) {
	req := appendStringField(nil, 1, sessionID)
	resp, err := c.invokeGRPC(ctx, "/kagent.api.v1.SessionService/RevertSession", req)
	if err != nil {
		return nil, err
	}
	return decodeSessionEnvelope(resp)
}

// DeleteSession deletes a session.
func (c *Client) DeleteSession(ctx context.Context, sessionID string, force bool) (*Session, error) {
	var req []byte
	req = appendStringField(req, 1, sessionID)
	if force {
		req = protowire.AppendTag(req, 2, protowire.VarintType)
		req = protowire.AppendVarint(req, 1)
	}
	resp, err := c.invokeGRPC(ctx, "/kagent.api.v1.SessionService/DeleteSession", req)
	if err != nil {
		return nil, err
	}
	return decodeSessionEnvelope(resp)
}

func (c *Client) invokeGRPC(ctx context.Context, method string, body []byte) ([]byte, error) {
	callCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	authCtx, err := c.auth.OutgoingGRPCContext(callCtx)
	if err != nil {
		return nil, err
	}
	req := rawBytes(body)
	var resp rawBytes
	err = c.conn.Invoke(authCtx, method, &req, &resp, grpc.ForceCodecV2(rawCodec{}))
	if err != nil && status.Code(err) == codes.Unauthenticated && c.auth != nil {
		// Retry once after invalidating any stale cached dynamic token.
		c.auth.Invalidate()
		if retryCtx, rerr := c.auth.OutgoingGRPCContext(callCtx); rerr == nil {
			resp = nil
			err = c.conn.Invoke(retryCtx, method, &req, &resp, grpc.ForceCodecV2(rawCodec{}))
		}
	}
	if err != nil {
		return nil, mapGRPCError(err)
	}
	return []byte(resp), nil
}

func mapGRPCError(err error) error {
	switch status.Code(err) {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", ErrSessionNotFound, status.Convert(err).Message())
	case codes.FailedPrecondition:
		return fmt.Errorf("%w: %s", ErrSessionUnrecoverable, status.Convert(err).Message())
	case codes.Unauthenticated:
		return fmt.Errorf("%w: %s", ErrUnauthorized, status.Convert(err).Message())
	case codes.PermissionDenied:
		return fmt.Errorf("%w: %s", ErrPermissionDenied, status.Convert(err).Message())
	default:
		return fmt.Errorf("kagent gRPC: %w", err)
	}
}

// --- raw protobuf codec ---

type rawBytes []byte

type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }

func (rawCodec) Marshal(v any) (mem.BufferSlice, error) {
	b, ok := v.(*rawBytes)
	if !ok {
		return nil, fmt.Errorf("rawCodec: unsupported marshal type %T", v)
	}
	return mem.BufferSlice{mem.SliceBuffer(*b)}, nil
}

func (rawCodec) Unmarshal(data mem.BufferSlice, v any) error {
	b, ok := v.(*rawBytes)
	if !ok {
		return fmt.Errorf("rawCodec: unsupported unmarshal type %T", v)
	}
	*b = data.Materialize()
	return nil
}

var _ encoding.CodecV2 = rawCodec{}

// --- protobuf wire encoders / decoders (kagent.api.v1) ---

func appendStringField(dst []byte, num protowire.Number, s string) []byte {
	if s == "" {
		return dst
	}
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	return protowire.AppendString(dst, s)
}

func appendBytesField(dst []byte, num protowire.Number, b []byte) []byte {
	if len(b) == 0 {
		return dst
	}
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	return protowire.AppendBytes(dst, b)
}

func encodeResourceRef(ref AgentRef) []byte {
	var b []byte
	b = appendStringField(b, 1, ref.Namespace)
	b = appendStringField(b, 2, ref.Name)
	return b
}

func encodePageRequest(limit int, pageToken string) []byte {
	var b []byte
	if limit > 0 {
		b = protowire.AppendTag(b, 1, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(limit))
	}
	b = appendStringField(b, 2, pageToken)
	return b
}

func encodeListAgentsRequest(namespace string, limit int, pageToken string) []byte {
	var b []byte
	b = appendStringField(b, 1, namespace)
	b = appendBytesField(b, 2, encodePageRequest(limit, pageToken))
	return b
}

func encodeCreateSessionRequest(agent AgentRef, requestID, name string) []byte {
	var b []byte
	b = appendStringField(b, 3, requestID)
	b = appendStringField(b, 4, name)
	b = appendBytesField(b, 5, encodeResourceRef(agent))
	return b
}

func encodeListSessionsRequest(allCreators bool, agent AgentRef, limit int, pageToken string) []byte {
	var b []byte
	if allCreators {
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, 1)
	}
	b = appendBytesField(b, 3, encodePageRequest(limit, pageToken))
	if agent.Namespace != "" && agent.Name != "" {
		b = appendBytesField(b, 6, encodeResourceRef(agent))
	}
	return b
}

func decodeListAgentsResponse(raw []byte) ([]Agent, string, error) {
	var (
		agents    []Agent
		nextToken string
	)
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, "", fmt.Errorf("kagent: decode ListAgentsResponse: %w", protowire.ParseError(n))
		}
		raw = raw[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, "", fmt.Errorf("kagent: decode Agent: %w", protowire.ParseError(m))
			}
			raw = raw[m:]
			a, err := decodeAgent(msg)
			if err != nil {
				return nil, "", err
			}
			if a.Ref.Namespace != "" && a.Ref.Name != "" {
				agents = append(agents, a)
			}
		case num == 2 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, "", fmt.Errorf("kagent: decode PageResponse: %w", protowire.ParseError(m))
			}
			raw = raw[m:]
			nextToken = decodePageResponse(msg)
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return nil, "", fmt.Errorf("kagent: skip ListAgentsResponse field: %w", protowire.ParseError(m))
			}
			raw = raw[m:]
		}
	}
	return agents, nextToken, nil
}

func decodeAgent(raw []byte) (Agent, error) {
	var out Agent
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return Agent{}, protowire.ParseError(n)
		}
		raw = raw[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return Agent{}, protowire.ParseError(m)
			}
			raw = raw[m:]
			out.Ref = decodeResourceRef(msg)
		case num == 2 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return Agent{}, protowire.ParseError(m)
			}
			raw = raw[m:]
			out.Description, out.Ready = decodeAgentStructuredObject(msg)
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return Agent{}, protowire.ParseError(m)
			}
			raw = raw[m:]
		}
	}
	return out, nil
}

func decodeAgentStructuredObject(raw []byte) (description string, ready bool) {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return "", false
		}
		raw = raw[n:]
		if num == 3 && typ == protowire.BytesType {
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return "", false
			}
			raw = raw[m:]
			var st structpb.Struct
			if proto.Unmarshal(msg, &st) == nil {
				m := st.AsMap()
				description = extractAgentDescription(m)
				ready = extractAgentReady(m)
			}
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, raw)
		if m < 0 {
			return description, ready
		}
		raw = raw[m:]
	}
	return description, ready
}

func extractAgentDescription(obj map[string]any) string {
	spec, _ := obj["spec"].(map[string]any)
	if spec == nil {
		return ""
	}
	if desc, ok := spec["description"].(string); ok && strings.TrimSpace(desc) != "" {
		return strings.TrimSpace(desc)
	}
	if tmpl, ok := spec["template"].(map[string]any); ok {
		if inline, ok := tmpl["inline"].(map[string]any); ok {
			if desc, ok := inline["description"].(string); ok && strings.TrimSpace(desc) != "" {
				return strings.TrimSpace(desc)
			}
		}
	}
	return ""
}

func extractAgentReady(obj map[string]any) bool {
	statusMap, _ := obj["status"].(map[string]any)
	if statusMap == nil {
		return true
	}
	conditions, _ := statusMap["conditions"].([]any)
	if len(conditions) == 0 {
		return true
	}
	for _, rawCond := range conditions {
		cond, _ := rawCond.(map[string]any)
		if cond == nil {
			continue
		}
		if t, _ := cond["type"].(string); t == "Ready" {
			st, _ := cond["status"].(string)
			return strings.EqualFold(st, "True")
		}
	}
	return true
}

func decodeListSessionsResponse(raw []byte) ([]*Session, string, error) {
	var (
		sessions  []*Session
		nextToken string
	)
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, "", fmt.Errorf("kagent: decode ListSessionsResponse: %w", protowire.ParseError(n))
		}
		raw = raw[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, "", fmt.Errorf("kagent: decode Session: %w", protowire.ParseError(m))
			}
			raw = raw[m:]
			s, err := decodeSession(msg)
			if err != nil {
				return nil, "", err
			}
			sessions = append(sessions, s)
		case num == 2 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, "", fmt.Errorf("kagent: decode PageResponse: %w", protowire.ParseError(m))
			}
			raw = raw[m:]
			nextToken = decodePageResponse(msg)
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return nil, "", protowire.ParseError(m)
			}
			raw = raw[m:]
		}
	}
	return sessions, nextToken, nil
}

func decodeSessionEnvelope(raw []byte) (*Session, error) {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		raw = raw[n:]
		if num == 1 && typ == protowire.BytesType {
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			return decodeSession(msg)
		}
		m := protowire.ConsumeFieldValue(num, typ, raw)
		if m < 0 {
			return nil, protowire.ParseError(m)
		}
		raw = raw[m:]
	}
	return nil, errors.New("kagent: empty session response")
}

func decodeSession(raw []byte) (*Session, error) {
	s := &Session{}
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		raw = raw[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.ID = v
		case num == 2 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.Creator = v
		case num == 5 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.PreparedRevision = v
		case num == 7 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.State = int(v)
		case num == 8 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.Operation = int(v)
		case num == 9 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.FailureReason, s.FailureMessage = decodeFailure(msg)
		case num == 10 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.CreatedAt = decodeTimestamp(msg)
		case num == 11 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.UpdatedAt = decodeTimestamp(msg)
		case num == 13 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.Name = v
		case num == 14 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.ContextID = v
		case num == 15 && typ == protowire.BytesType:
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
			s.Agent = decodeAgentProvenance(msg)
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			raw = raw[m:]
		}
	}
	if s.ContextID == "" {
		s.ContextID = s.ID
	}
	return s, nil
}

func decodeResourceRef(raw []byte) AgentRef {
	var ref AgentRef
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return ref
		}
		raw = raw[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return ref
			}
			raw = raw[m:]
			ref.Namespace = v
		case num == 2 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return ref
			}
			raw = raw[m:]
			ref.Name = v
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return ref
			}
			raw = raw[m:]
		}
	}
	return ref
}

func decodeAgentProvenance(raw []byte) AgentRef {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return AgentRef{}
		}
		raw = raw[n:]
		if num == 1 && typ == protowire.BytesType {
			msg, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return AgentRef{}
			}
			return decodeResourceRef(msg)
		}
		m := protowire.ConsumeFieldValue(num, typ, raw)
		if m < 0 {
			return AgentRef{}
		}
		raw = raw[m:]
	}
	return AgentRef{}
}

func decodeFailure(raw []byte) (reason, message string) {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return reason, message
		}
		raw = raw[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return reason, message
			}
			raw = raw[m:]
			reason = v
		case num == 2 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return reason, message
			}
			raw = raw[m:]
			message = v
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return reason, message
			}
			raw = raw[m:]
		}
	}
	return reason, message
}

func decodePageResponse(raw []byte) string {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return ""
		}
		raw = raw[n:]
		if num == 1 && typ == protowire.BytesType {
			v, m := protowire.ConsumeString(raw)
			if m < 0 {
				return ""
			}
			return v
		}
		m := protowire.ConsumeFieldValue(num, typ, raw)
		if m < 0 {
			return ""
		}
		raw = raw[m:]
	}
	return ""
}

func decodeTimestamp(raw []byte) time.Time {
	var sec, nanos int64
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return time.Time{}
		}
		raw = raw[n:]
		switch {
		case num == 1 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				return time.Time{}
			}
			raw = raw[m:]
			sec = int64(v)
		case num == 2 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				return time.Time{}
			}
			raw = raw[m:]
			nanos = int64(v)
		default:
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				return time.Time{}
			}
			raw = raw[m:]
		}
	}
	if sec == 0 && nanos == 0 {
		return time.Time{}
	}
	return time.Unix(sec, nanos).UTC()
}

func parseGRPCTarget(raw string) (target string, useTLS bool, err error) {
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			return "", false, fmt.Errorf("kagent: invalid gRPC URL %q", raw)
		}
		host := u.Host
		if u.Port() == "" {
			if u.Scheme == "https" {
				host += ":443"
			} else {
				host += ":80"
			}
		}
		return "dns:///" + host, u.Scheme == "https", nil
	}
	if strings.Contains(raw, "://") {
		return raw, false, nil
	}
	return "dns:///" + raw, false, nil
}

func buildTLSConfig(caFile string, insecureSkipVerify bool) (*tls.Config, error) {
	caFile = strings.TrimSpace(caFile)
	if caFile == "" && !insecureSkipVerify {
		return nil, nil
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: insecureSkipVerify, //nolint:gosec // explicit opt-in flag
	}
	if caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("kagent: read CA file %s: %w", caFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("kagent: no valid PEM certificates in %s", caFile)
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}
