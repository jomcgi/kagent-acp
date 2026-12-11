package acp

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/jomcgi/kagent-acp/kagent"
)

// Backend abstracts the upstream kagent client for unit testing.
type Backend interface {
	ListAgents(ctx context.Context, namespace string) ([]kagent.Agent, error)
	CreateSession(ctx context.Context, agent kagent.AgentRef, requestID, name string) (*kagent.Session, error)
	GetSession(ctx context.Context, sessionID string) (*kagent.Session, error)
	ListSessions(ctx context.Context, opts kagent.ListSessionsOptions) ([]*kagent.Session, error)
	UpdateSessionName(ctx context.Context, sessionID, name string) (*kagent.Session, error)
	RevertSession(ctx context.Context, sessionID string) (*kagent.Session, error)
	DeleteSession(ctx context.Context, sessionID string, force bool) (*kagent.Session, error)
	Send(ctx context.Context, agent kagent.AgentRef, msg kagent.Message) (*kagent.Task, error)
	Subscribe(ctx context.Context, agent kagent.AgentRef, taskID string, onEvent func(kagent.StreamEvent)) (*kagent.Task, error)
	GetTask(ctx context.Context, agent kagent.AgentRef, taskID string) (*kagent.Task, error)
	ListTasks(ctx context.Context, agent kagent.AgentRef, contextID string) ([]*kagent.Task, error)
	CancelTask(ctx context.Context, agent kagent.AgentRef, taskID string) (*kagent.Task, error)
}

// ClientBackend adapts *kagent.Client to Backend.
type ClientBackend struct {
	Client *kagent.Client
}

func (b *ClientBackend) ListAgents(ctx context.Context, ns string) ([]kagent.Agent, error) {
	return b.Client.ListAgents(ctx, ns)
}
func (b *ClientBackend) CreateSession(ctx context.Context, agent kagent.AgentRef, reqID, name string) (*kagent.Session, error) {
	return b.Client.CreateSession(ctx, agent, reqID, name)
}
func (b *ClientBackend) GetSession(ctx context.Context, id string) (*kagent.Session, error) {
	return b.Client.GetSession(ctx, id)
}
func (b *ClientBackend) ListSessions(ctx context.Context, opts kagent.ListSessionsOptions) ([]*kagent.Session, error) {
	return b.Client.ListSessions(ctx, opts)
}
func (b *ClientBackend) UpdateSessionName(ctx context.Context, id, name string) (*kagent.Session, error) {
	return b.Client.UpdateSessionName(ctx, id, name)
}
func (b *ClientBackend) RevertSession(ctx context.Context, id string) (*kagent.Session, error) {
	return b.Client.RevertSession(ctx, id)
}
func (b *ClientBackend) DeleteSession(ctx context.Context, id string, force bool) (*kagent.Session, error) {
	return b.Client.DeleteSession(ctx, id, force)
}
func (b *ClientBackend) Send(ctx context.Context, agent kagent.AgentRef, msg kagent.Message) (*kagent.Task, error) {
	return b.Client.A2A().Send(ctx, agent, msg)
}
func (b *ClientBackend) Subscribe(ctx context.Context, agent kagent.AgentRef, taskID string, onEvent func(kagent.StreamEvent)) (*kagent.Task, error) {
	return b.Client.A2A().Subscribe(ctx, agent, taskID, onEvent)
}
func (b *ClientBackend) GetTask(ctx context.Context, agent kagent.AgentRef, taskID string) (*kagent.Task, error) {
	return b.Client.A2A().GetTask(ctx, agent, taskID)
}
func (b *ClientBackend) ListTasks(ctx context.Context, agent kagent.AgentRef, contextID string) ([]*kagent.Task, error) {
	return b.Client.A2A().ListTasks(ctx, agent, contextID)
}
func (b *ClientBackend) CancelTask(ctx context.Context, agent kagent.AgentRef, taskID string) (*kagent.Task, error) {
	return b.Client.A2A().CancelTask(ctx, agent, taskID)
}

// UnconfiguredBackend is used when kagent-acp starts without a configured
// controller URL (for example, on first launch from an ACP Registry install).
// It allows ACP initialize to succeed and advertise terminal setup auth, while
// returning ErrAuthRequired on session operations until configured.
type UnconfiguredBackend struct{}

var errNotConfigured = fmt.Errorf("%w: kagent is not configured yet — run 'kagent-acp --setup' or pass --url", kagent.ErrAuthRequired)

func (UnconfiguredBackend) ListAgents(context.Context, string) ([]kagent.Agent, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) CreateSession(context.Context, kagent.AgentRef, string, string) (*kagent.Session, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) GetSession(context.Context, string) (*kagent.Session, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) ListSessions(context.Context, kagent.ListSessionsOptions) ([]*kagent.Session, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) UpdateSessionName(context.Context, string, string) (*kagent.Session, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) RevertSession(context.Context, string) (*kagent.Session, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) DeleteSession(context.Context, string, bool) (*kagent.Session, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) Send(context.Context, kagent.AgentRef, kagent.Message) (*kagent.Task, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) Subscribe(context.Context, kagent.AgentRef, string, func(kagent.StreamEvent)) (*kagent.Task, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) GetTask(context.Context, kagent.AgentRef, string) (*kagent.Task, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) ListTasks(context.Context, kagent.AgentRef, string) ([]*kagent.Task, error) {
	return nil, errNotConfigured
}
func (UnconfiguredBackend) CancelTask(context.Context, kagent.AgentRef, string) (*kagent.Task, error) {
	return nil, errNotConfigured
}

// SignInFlow abstracts interactive sign-in / sign-out (e.g. *kagent.OIDCAuthenticator).
type SignInFlow interface {
	SignIn(ctx context.Context, prompt kagent.OIDCPromptFunc) error
	Logout() error
}

// Config configures an ACP Server.
type Config struct {
	Backend      Backend
	SignIn       SignInFlow
	Version      string
	Namespace    string
	DefaultAgent string
	AllCreators  bool
	// StateFile optionally persists local draft sessionId -> kagent sessionId
	// mappings so client restarts can resume sessions created via session/new.
	StateFile string
	In        io.Reader
	Out       io.Writer
	Err       io.Writer
}

type sessionState struct {
	acpID           string
	kagentSessionID string
	contextID       string
	agent           kagent.AgentRef
	cwd             string
	activeTaskID    string
	activeCancel    context.CancelFunc
	promptRunning   bool
}

// Server serves ACP JSON-RPC 2.0 over stdio backed directly by kagent.
type Server struct {
	cfg Config

	in     io.Reader
	out    io.Writer
	errOut io.Writer

	writeMu sync.Mutex
	callSeq atomic.Int64

	pendingMu    sync.Mutex
	pendingCalls map[string]chan Response

	mu         sync.Mutex
	sessions   map[string]*sessionState
	sessionMap map[string]string // acpSessionID -> kagentSessionID
}

// NewServer creates an ACP Server.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Backend == nil {
		return nil, errors.New("acp: backend is required")
	}
	if strings.TrimSpace(cfg.Version) == "" {
		cfg.Version = "0.1.0"
	}
	if cfg.In == nil {
		cfg.In = os.Stdin
	}
	if cfg.Out == nil {
		cfg.Out = os.Stdout
	}
	if cfg.Err == nil {
		cfg.Err = os.Stderr
	}

	s := &Server{
		cfg:          cfg,
		in:           cfg.In,
		out:          cfg.Out,
		errOut:       cfg.Err,
		pendingCalls: make(map[string]chan Response),
		sessions:     make(map[string]*sessionState),
		sessionMap:   make(map[string]string),
	}
	s.loadStateFile()
	return s, nil
}

// Run reads newline-delimited JSON-RPC 2.0 messages until EOF or ctx cancellation.
func (s *Server) Run(ctx context.Context) error {
	scanner := bufio.NewScanner(s.in)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)

	var wg sync.WaitGroup
	defer wg.Wait()

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		// Distinguish incoming requests/notifications (have "method") from client
		// responses to our own outgoing requests (e.g. elicitation/create).
		var envelope struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id,omitempty"`
			Method  string          `json:"method,omitempty"`
			Params  json.RawMessage `json:"params,omitempty"`
			Result  json.RawMessage `json:"result,omitempty"`
			Error   *RPCError       `json:"error,omitempty"`
		}
		if err := json.Unmarshal([]byte(line), &envelope); err != nil {
			s.writeError(nil, ErrCodeParseError, "parse error: "+err.Error())
			continue
		}
		if envelope.Method == "" && len(envelope.ID) > 0 {
			s.deliverClientResponse(Response{
				JSONRPC: envelope.JSONRPC,
				ID:      envelope.ID,
				Result:  envelope.Result,
				Error:   envelope.Error,
			})
			continue
		}

		req := Request{
			JSONRPC: envelope.JSONRPC,
			ID:      envelope.ID,
			Method:  envelope.Method,
			Params:  envelope.Params,
		}
		if req.JSONRPC != "" && req.JSONRPC != JSONRPCVersion {
			s.writeError(req.ID, ErrCodeInvalidRequest, "unsupported jsonrpc version")
			continue
		}

		// Handle session/prompt and authenticate asynchronously so session/cancel
		// and client elicitation responses can arrive while they are in flight.
		switch req.Method {
		case MethodSessionPrompt:
			r := req
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.handleSessionPrompt(ctx, &r)
			}()
			continue
		case MethodAuthenticate:
			r := req
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.handleAuthenticate(ctx, &r)
			}()
			continue
		}

		s.dispatch(ctx, &req)
	}
	return scanner.Err()
}

func (s *Server) dispatch(ctx context.Context, req *Request) {
	switch req.Method {
	case MethodInitialize:
		s.handleInitialize(req)
	case MethodLogout, MethodAuthLogout:
		s.handleLogout(req)
	case MethodSessionNew:
		s.handleSessionNew(ctx, req)
	case MethodSessionList:
		s.handleSessionList(ctx, req)
	case MethodSessionLoad:
		s.handleSessionLoad(ctx, req, true)
	case MethodSessionResume:
		s.handleSessionLoad(ctx, req, false)
	case MethodSessionSetModel:
		s.handleSessionSetModel(ctx, req)
	case MethodSessionSetConfigOption:
		s.handleSessionSetConfigOption(ctx, req)
	case MethodSessionCancel:
		s.handleSessionCancel(ctx, req)
	default:
		if !req.IsNotification() {
			s.writeError(req.ID, ErrCodeMethodNotFound, fmt.Sprintf("method not found: %s", req.Method))
		}
	}
}

func (s *Server) handleInitialize(req *Request) {
	caps := AgentCapabilities{
		LoadSession: true,
		SessionCapabilities: &SessionCapabilities{
			List:   &EmptyObject{},
			Resume: &EmptyObject{},
		},
		PromptCapabilities: &PromptCapabilities{
			Image:           true,
			EmbeddedContext: true,
		},
	}
	authMethods := []AuthMethod{}
	if s.cfg.SignIn != nil {
		caps.Auth = &AuthCapabilities{Logout: &EmptyObject{}}
		authMethods = []AuthMethod{
			{
				ID:          "oidc",
				Type:        "agent",
				Name:        "Sign in with OIDC",
				Description: "Sign in to kagent in your browser using your identity",
			},
		}
	} else {
		authMethods = []AuthMethod{
			{
				ID:          "setup",
				Type:        "terminal",
				Name:        "Configure kagent",
				Description: "Configure kagent controller URL and authentication",
				Args:        []string{"--setup"},
			},
		}
	}
	s.writeResult(req.ID, InitializeResult{
		ProtocolVersion:   ProtocolVersion,
		AgentInfo:         Implementation{Name: AgentName, Title: AgentTitle, Version: s.cfg.Version},
		AgentCapabilities: caps,
		AuthMethods:       authMethods,
	})
}

func (s *Server) handleAuthenticate(ctx context.Context, req *Request) {
	if s.cfg.SignIn == nil {
		s.writeResult(req.ID, EmptyObject{})
		return
	}
	var params AuthenticateParams
	if len(req.Params) > 0 && string(req.Params) != "null" {
		if err := json.Unmarshal(req.Params, &params); err != nil {
			s.writeError(req.ID, ErrCodeInvalidParams, "invalid authenticate params: "+err.Error())
			return
		}
	}
	if params.MethodID != "" && params.MethodID != "oidc" {
		s.writeError(req.ID, ErrCodeInvalidParams, fmt.Sprintf("unsupported auth method %q", params.MethodID))
		return
	}

	var activeElicitationID string
	promptFn := func(pctx context.Context, verifyURL, userCode string) error {
		elicitationID := "kagent-auth-" + uuid.NewString()
		activeElicitationID = elicitationID
		msg := "Sign in to kagent in your browser"
		if userCode != "" {
			msg = fmt.Sprintf("Sign in to kagent in your browser (code: %s)", userCode)
		}
		resp, err := s.callClient(pctx, MethodElicitationCreate, ElicitationCreateURLParams{
			Mode:          "url",
			ElicitationID: elicitationID,
			URL:           verifyURL,
			Message:       msg,
			RequestID:     req.ID,
		})
		if err != nil {
			return fmt.Errorf("request browser sign-in: %w", err)
		}
		if resp.Error != nil {
			return fmt.Errorf("client rejected browser sign-in: %s", resp.Error.Message)
		}
		var res ElicitationCreateResult
		if raw, ok := resp.Result.(json.RawMessage); ok && len(raw) > 0 {
			_ = json.Unmarshal(raw, &res)
		}
		if res.Action != "" && res.Action != "accept" {
			return fmt.Errorf("sign-in %s by user", res.Action)
		}
		return nil
	}

	err := s.cfg.SignIn.SignIn(ctx, promptFn)
	if activeElicitationID != "" {
		s.writeJSON(Notification{
			JSONRPC: JSONRPCVersion,
			Method:  MethodElicitationComplete,
			Params:  ElicitationCompleteParams{ElicitationID: activeElicitationID},
		})
	}
	if err != nil {
		s.writeError(req.ID, ErrCodeAuthRequired, err.Error())
		return
	}
	s.writeResult(req.ID, EmptyObject{})
}

func (s *Server) handleLogout(req *Request) {
	if s.cfg.SignIn != nil {
		if err := s.cfg.SignIn.Logout(); err != nil {
			s.writeError(req.ID, ErrCodeServerError, fmt.Sprintf("logout: %v", err))
			return
		}
	}
	s.writeResult(req.ID, EmptyObject{})
}

func (s *Server) writeBackendError(id json.RawMessage, prefix string, err error) {
	code := ErrCodeServerError
	if errors.Is(err, kagent.ErrAuthRequired) || errors.Is(err, kagent.ErrUnauthorized) {
		code = ErrCodeAuthRequired
	}
	s.writeError(id, code, fmt.Sprintf("%s: %v", prefix, err))
}

func (s *Server) callClient(ctx context.Context, method string, params any) (Response, error) {
	callID := fmt.Sprintf("kagent-cli-%d", s.callSeq.Add(1))
	ch := make(chan Response, 1)
	s.pendingMu.Lock()
	s.pendingCalls[callID] = ch
	s.pendingMu.Unlock()
	defer func() {
		s.pendingMu.Lock()
		delete(s.pendingCalls, callID)
		s.pendingMu.Unlock()
	}()

	s.writeJSON(OutgoingRequest{
		JSONRPC: JSONRPCVersion,
		ID:      callID,
		Method:  method,
		Params:  params,
	})

	select {
	case <-ctx.Done():
		return Response{}, ctx.Err()
	case resp := <-ch:
		return resp, nil
	}
}

func (s *Server) deliverClientResponse(resp Response) {
	var idStr string
	if err := json.Unmarshal(resp.ID, &idStr); err != nil {
		idStr = strings.TrimSpace(string(resp.ID))
	}
	s.pendingMu.Lock()
	ch := s.pendingCalls[idStr]
	s.pendingMu.Unlock()
	if ch != nil {
		select {
		case ch <- resp:
		default:
		}
	}
}

func (s *Server) handleSessionNew(ctx context.Context, req *Request) {
	var params SessionNewParams
	if len(req.Params) > 0 && string(req.Params) != "null" {
		if err := json.Unmarshal(req.Params, &params); err != nil {
			s.writeError(req.ID, ErrCodeInvalidParams, "invalid session/new params: "+err.Error())
			return
		}
	}

	agents, err := s.listSortedAgents(ctx)
	if err != nil {
		s.writeBackendError(req.ID, "list kagent agents", err)
		return
	}
	if len(agents) == 0 {
		s.writeError(req.ID, ErrCodeServerError, "no kagent agents available for your identity")
		return
	}

	requested := strings.TrimSpace(params.Model)
	if requested == "" && params.Meta != nil {
		if m, ok := params.Meta["model"].(string); ok {
			requested = strings.TrimSpace(m)
		}
	}
	selected := selectAgent(agents, requested, s.cfg.DefaultAgent)

	acpID := uuid.NewString()
	s.mu.Lock()
	s.sessions[acpID] = &sessionState{
		acpID: acpID,
		agent: selected.Ref,
		cwd:   strings.TrimSpace(params.Cwd),
	}
	s.mu.Unlock()

	models, configOpts := buildModelMetadata(agents, selected.Ref)
	s.writeResult(req.ID, SessionNewResult{
		SessionID:     acpID,
		Models:        models,
		ConfigOptions: configOpts,
	})
	s.emitAvailableCommands(acpID)
}

func (s *Server) handleSessionList(ctx context.Context, req *Request) {
	var params SessionListParams
	if len(req.Params) > 0 && string(req.Params) != "null" {
		if err := json.Unmarshal(req.Params, &params); err != nil {
			s.writeError(req.ID, ErrCodeInvalidParams, "invalid session/list params: "+err.Error())
			return
		}
	}

	fallbackCwd := strings.TrimSpace(params.Cwd)
	if fallbackCwd == "" {
		fallbackCwd = "/"
	}

	sessions, err := s.cfg.Backend.ListSessions(ctx, kagent.ListSessionsOptions{
		AllCreators: s.cfg.AllCreators,
	})
	if err != nil {
		s.writeBackendError(req.ID, "list kagent sessions", err)
		return
	}

	// Sort newest-first by UpdatedAt (falling back to CreatedAt).
	sort.SliceStable(sessions, func(i, j int) bool {
		ti := sessionTimestamp(sessions[i])
		tj := sessionTimestamp(sessions[j])
		if !ti.Equal(tj) {
			return ti.After(tj)
		}
		return sessions[i].ID > sessions[j].ID
	})

	out := make([]SessionInfo, 0, len(sessions))
	for _, sess := range sessions {
		if sess == nil || sess.ID == "" {
			continue
		}
		if sess.State == kagent.RuntimeDeleted || sess.State == kagent.RuntimeDeleting {
			continue
		}
		title := strings.TrimSpace(sess.Name)
		if title == "" {
			shortID := sess.ID
			if len(shortID) > 8 {
				shortID = shortID[:8]
			}
			if agentID := sess.Agent.ID(); agentID != "" {
				title = fmt.Sprintf("%s · %s", agentID, shortID)
			} else {
				title = shortID
			}
		}
		updatedAt := ""
		if ts := sessionTimestamp(sess); !ts.IsZero() {
			updatedAt = ts.UTC().Format(time.RFC3339)
		}
		info := SessionInfo{
			SessionID: sess.ID,
			Cwd:       fallbackCwd,
			Title:     title,
			UpdatedAt: updatedAt,
		}
		if agentID := sess.Agent.ID(); agentID != "" {
			info.Meta = map[string]any{
				"agent": agentID,
				"state": kagent.RuntimeStateName(sess.State),
			}
		}
		out = append(out, info)
	}

	s.writeResult(req.ID, SessionListResult{Sessions: out})
}

func (s *Server) handleSessionLoad(ctx context.Context, req *Request, replayHistory bool) {
	var params SessionLoadParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		s.writeError(req.ID, ErrCodeInvalidParams, "invalid session/load params: "+err.Error())
		return
	}
	acpID := strings.TrimSpace(params.SessionID)
	if acpID == "" {
		s.writeError(req.ID, ErrCodeInvalidParams, "sessionId is required")
		return
	}

	kagentID := s.resolveKagentSessionID(acpID)
	sess, err := s.cfg.Backend.GetSession(ctx, kagentID)
	if err != nil {
		s.writeBackendError(req.ID, fmt.Sprintf("get kagent session %s", kagentID), err)
		return
	}

	agents, err := s.listSortedAgents(ctx)
	if err != nil {
		s.writeBackendError(req.ID, "list kagent agents", err)
		return
	}

	ctxID := sess.ContextID
	if ctxID == "" {
		ctxID = sess.ID
	}

	s.mu.Lock()
	s.sessions[acpID] = &sessionState{
		acpID:           acpID,
		kagentSessionID: sess.ID,
		contextID:       ctxID,
		agent:           sess.Agent,
		cwd:             strings.TrimSpace(params.Cwd),
	}
	s.mu.Unlock()

	if replayHistory && sess.Agent.Namespace != "" && sess.Agent.Name != "" {
		tasks, terr := s.cfg.Backend.ListTasks(ctx, sess.Agent, ctxID)
		if terr != nil {
			fmt.Fprintf(s.errOut, "kagent-acp: list tasks for %s: %v\n", sess.ID, terr)
		} else {
			s.replayTasks(acpID, tasks)
		}
	}

	models, configOpts := buildModelMetadata(agents, sess.Agent)
	s.writeResult(req.ID, SessionLoadResult{
		Models:        models,
		ConfigOptions: configOpts,
	})
	s.emitAvailableCommands(acpID)
}

func (s *Server) handleSessionSetModel(ctx context.Context, req *Request) {
	var params SessionSetModelParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		s.writeError(req.ID, ErrCodeInvalidParams, "invalid session/set_model params: "+err.Error())
		return
	}
	if err := s.setSessionModel(ctx, params.SessionID, params.ModelID); err != nil {
		s.writeError(req.ID, ErrCodeServerError, err.Error())
		return
	}
	s.writeResult(req.ID, EmptyObject{})
}

func (s *Server) handleSessionSetConfigOption(ctx context.Context, req *Request) {
	var params SessionSetConfigOptionParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		s.writeError(req.ID, ErrCodeInvalidParams, "invalid session/set_config_option params: "+err.Error())
		return
	}
	if params.ConfigID != ConfigIDModel {
		s.writeError(req.ID, ErrCodeInvalidParams, fmt.Sprintf("unknown config option %q", params.ConfigID))
		return
	}
	if err := s.setSessionModel(ctx, params.SessionID, params.Value); err != nil {
		s.writeError(req.ID, ErrCodeServerError, err.Error())
		return
	}
	agents, err := s.listSortedAgents(ctx)
	if err != nil {
		s.writeError(req.ID, ErrCodeServerError, err.Error())
		return
	}
	ref, _ := kagent.ParseAgentRef(params.Value)
	_, configOpts := buildModelMetadata(agents, ref)
	s.writeResult(req.ID, SessionSetConfigOptionResult{ConfigOptions: configOpts})
	s.emitSessionUpdate(params.SessionID, ConfigOptionUpdate{
		SessionUpdate: UpdateConfigOptionUpdate,
		ConfigOptions: configOpts,
	})
}

func (s *Server) setSessionModel(ctx context.Context, acpID, modelID string) error {
	ref, ok := kagent.ParseAgentRef(modelID)
	if !ok {
		return fmt.Errorf("invalid modelId %q (expected namespace/name)", modelID)
	}
	s.mu.Lock()
	st := s.sessions[acpID]
	if st == nil {
		s.mu.Unlock()
		return fmt.Errorf("unknown session %q", acpID)
	}
	if st.kagentSessionID != "" && st.agent != ref {
		bound := st.agent.ID()
		s.mu.Unlock()
		return fmt.Errorf("session is already bound to %s; start a new session to use %s", bound, ref.ID())
	}
	st.agent = ref
	s.mu.Unlock()
	_ = ctx
	return nil
}

func (s *Server) handleSessionCancel(ctx context.Context, req *Request) {
	var params SessionCancelParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return
	}
	s.mu.Lock()
	st := s.sessions[params.SessionID]
	var (
		cancelFn context.CancelFunc
		agent    kagent.AgentRef
		taskID   string
	)
	if st != nil {
		cancelFn = st.activeCancel
		agent = st.agent
		taskID = st.activeTaskID
	}
	s.mu.Unlock()

	if taskID != "" && agent.Namespace != "" && agent.Name != "" {
		if _, err := s.cfg.Backend.CancelTask(ctx, agent, taskID); err != nil {
			fmt.Fprintf(s.errOut, "kagent-acp: cancel task %s: %v\n", taskID, err)
		}
	}
	if cancelFn != nil {
		cancelFn()
	}
}

func (s *Server) handleSessionPrompt(ctx context.Context, req *Request) {
	var params SessionPromptParams
	if err := json.Unmarshal(req.Params, &params); err != nil {
		s.writeError(req.ID, ErrCodeInvalidParams, "invalid session/prompt params: "+err.Error())
		return
	}
	acpID := strings.TrimSpace(params.SessionID)
	if acpID == "" {
		s.writeError(req.ID, ErrCodeInvalidParams, "sessionId is required")
		return
	}

	s.mu.Lock()
	st := s.sessions[acpID]
	if st == nil {
		s.mu.Unlock()
		s.writeError(req.ID, ErrCodeInvalidParams, fmt.Sprintf("unknown session %q", acpID))
		return
	}
	if st.promptRunning {
		s.mu.Unlock()
		s.writeError(req.ID, ErrCodeServerError, "another prompt is already running on this session")
		return
	}
	turnCtx, turnCancel := context.WithCancel(ctx)
	st.promptRunning = true
	st.activeCancel = turnCancel
	st.activeTaskID = ""
	s.mu.Unlock()

	defer func() {
		turnCancel()
		s.mu.Lock()
		st.promptRunning = false
		st.activeCancel = nil
		st.activeTaskID = ""
		s.mu.Unlock()
	}()

	parts, plainText := buildA2AParts(params.Prompt)
	if len(parts) == 0 {
		s.writeError(req.ID, ErrCodeInvalidParams, "prompt contains no content")
		return
	}

	userText := extractUserText(plainText)

	// Intercept built-in kagent slash commands locally.
	if handled, reply, err := s.maybeHandleSlashCommand(turnCtx, st, strings.TrimSpace(userText)); handled {
		if err != nil {
			s.writeError(req.ID, ErrCodeServerError, err.Error())
			return
		}
		if reply != "" {
			s.emitTextChunk(acpID, UpdateAgentMessageChunk, reply)
		}
		s.writeResult(req.ID, SessionPromptResult{StopReason: "end_turn"})
		return
	}

	// Lazily bind a new kagent Session on the first real user prompt.
	if err := s.ensureBoundSession(turnCtx, st, userText); err != nil {
		s.writeBackendError(req.ID, "create kagent session", err)
		return
	}

	msgID := strings.TrimSpace(params.MessageID)
	if msgID == "" {
		msgID = uuid.NewString()
	}

	task, err := s.cfg.Backend.Send(turnCtx, st.agent, kagent.Message{
		MessageID: msgID,
		ContextID: st.contextID,
		Role:      "ROLE_USER",
		Parts:     parts,
	})
	if err != nil {
		if errors.Is(err, context.Canceled) {
			s.writeResult(req.ID, SessionPromptResult{StopReason: "cancelled"})
			return
		}
		s.writeBackendError(req.ID, fmt.Sprintf("send to %s", st.agent.ID()), err)
		return
	}

	s.mu.Lock()
	st.activeTaskID = task.ID
	s.mu.Unlock()

	emitter := newTurnEmitter(s, acpID)
	finalTask := task
	if !kagent.Quiescent(task.Status.State) {
		var subErr error
		finalTask, subErr = s.streamTaskUntilQuiescent(turnCtx, st.agent, task.ID, emitter)
		if subErr != nil {
			if errors.Is(subErr, context.Canceled) {
				s.writeResult(req.ID, SessionPromptResult{StopReason: "cancelled"})
				return
			}
			s.writeError(req.ID, ErrCodeServerError, fmt.Sprintf("stream task %s: %v", task.ID, subErr))
			return
		}
	}

	if finalTask != nil {
		emitter.applyFinalTask(finalTask)
		switch finalTask.Status.State {
		case kagent.StateCanceled:
			s.writeResult(req.ID, SessionPromptResult{StopReason: "cancelled"})
			return
		case kagent.StateFailed, kagent.StateRejected:
			errMsg := taskStatusText(finalTask)
			if errMsg == "" {
				errMsg = fmt.Sprintf("kagent task ended with state %s", finalTask.Status.State)
			}
			s.writeError(req.ID, ErrCodeServerError, errMsg)
			return
		case kagent.StateInputRequired, kagent.StateAuthRequired:
			if msg := taskStatusText(finalTask); msg != "" && !emitter.emittedText {
				s.emitTextChunk(acpID, UpdateAgentMessageChunk, msg)
			}
		}
	}

	s.writeResult(req.ID, SessionPromptResult{StopReason: "end_turn"})
}

func (s *Server) ensureBoundSession(ctx context.Context, st *sessionState, firstPrompt string) error {
	s.mu.Lock()
	alreadyBound := st.kagentSessionID != ""
	agent := st.agent
	acpID := st.acpID
	s.mu.Unlock()
	if alreadyBound {
		return nil
	}

	title := deriveSessionTitle(firstPrompt)
	sess, err := s.cfg.Backend.CreateSession(ctx, agent, acpID, title)
	if err != nil {
		return fmt.Errorf("create kagent session for %s: %w", agent.ID(), err)
	}
	ctxID := sess.ContextID
	if ctxID == "" {
		ctxID = sess.ID
	}

	s.mu.Lock()
	st.kagentSessionID = sess.ID
	st.contextID = ctxID
	s.sessionMap[acpID] = sess.ID
	s.mu.Unlock()
	s.saveStateFile()
	return nil
}

func (s *Server) streamTaskUntilQuiescent(ctx context.Context, agent kagent.AgentRef, taskID string, emitter *turnEmitter) (*kagent.Task, error) {
	for {
		task, err := s.cfg.Backend.Subscribe(ctx, agent, taskID, emitter.onEvent)
		if err == nil && task != nil && kagent.Quiescent(task.Status.State) {
			return task, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, kagent.ErrStreamIdle) || errors.Is(err, kagent.ErrStreamEnded) {
			polled, perr := s.cfg.Backend.GetTask(ctx, agent, taskID)
			if perr != nil {
				return nil, perr
			}
			if kagent.Quiescent(polled.Status.State) {
				return polled, nil
			}
			continue
		}
		return nil, err
	}
}

// --- Slash commands ---

func (s *Server) maybeHandleSlashCommand(ctx context.Context, st *sessionState, text string) (bool, string, error) {
	if !strings.HasPrefix(text, "/") {
		return false, "", nil
	}
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return false, "", nil
	}
	cmd := strings.ToLower(fields[0])
	arg := strings.TrimSpace(strings.TrimPrefix(text, fields[0]))

	switch cmd {
	case "/agents", "/kagent-agents":
		agents, err := s.listSortedAgents(ctx)
		if err != nil {
			return true, "", err
		}
		var b strings.Builder
		b.WriteString("Available kagent agents:\n")
		for _, a := range agents {
			status := "ready"
			if !a.Ready {
				status = "not-ready"
			}
			fmt.Fprintf(&b, "- `%s` (%s)", a.Ref.ID(), status)
			if a.Description != "" {
				fmt.Fprintf(&b, " — %s", a.Description)
			}
			b.WriteByte('\n')
		}
		return true, b.String(), nil

	case "/sessions", "/kagent-sessions":
		sessions, err := s.cfg.Backend.ListSessions(ctx, kagent.ListSessionsOptions{AllCreators: s.cfg.AllCreators})
		if err != nil {
			return true, "", err
		}
		var b strings.Builder
		b.WriteString("Your kagent sessions:\n")
		count := 0
		for _, sess := range sessions {
			if sess == nil || sess.State == kagent.RuntimeDeleted {
				continue
			}
			name := sess.Name
			if name == "" {
				name = "(unnamed)"
			}
			fmt.Fprintf(&b, "- `%s` [%s] `%s` — %s\n", sess.ID, kagent.RuntimeStateName(sess.State), sess.Agent.ID(), name)
			count++
			if count >= 25 {
				break
			}
		}
		if count == 0 {
			b.WriteString("(none)\n")
		}
		return true, b.String(), nil

	case "/status", "/kagent-status":
		if st.kagentSessionID == "" {
			return true, fmt.Sprintf("Session not yet started (selected agent: `%s`). Send a message to create a kagent session.", st.agent.ID()), nil
		}
		sess, err := s.cfg.Backend.GetSession(ctx, st.kagentSessionID)
		if err != nil {
			return true, "", err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "kagent session `%s`\n", sess.ID)
		fmt.Fprintf(&b, "- Agent: `%s`\n", sess.Agent.ID())
		fmt.Fprintf(&b, "- State: `%s`\n", kagent.RuntimeStateName(sess.State))
		if sess.Name != "" {
			fmt.Fprintf(&b, "- Name: %s\n", sess.Name)
		}
		if sess.FailureReason != "" {
			fmt.Fprintf(&b, "- Failure: %s (%s)\n", sess.FailureReason, sess.FailureMessage)
		}
		return true, b.String(), nil

	case "/rename", "/kagent-rename":
		if st.kagentSessionID == "" {
			return true, "No active kagent session yet.", nil
		}
		if arg == "" {
			return true, "Usage: `/rename <new title>`", nil
		}
		sess, err := s.cfg.Backend.UpdateSessionName(ctx, st.kagentSessionID, arg)
		if err != nil {
			return true, "", err
		}
		return true, fmt.Sprintf("Renamed session `%s` to %q.", sess.ID, sess.Name), nil

	case "/revert", "/kagent-revert":
		if st.kagentSessionID == "" {
			return true, "No active kagent session yet.", nil
		}
		sess, err := s.cfg.Backend.RevertSession(ctx, st.kagentSessionID)
		if err != nil {
			return true, "", err
		}
		return true, fmt.Sprintf("Reverted session `%s` (state: `%s`).", sess.ID, kagent.RuntimeStateName(sess.State)), nil

	case "/delete", "/kagent-delete":
		if st.kagentSessionID == "" {
			return true, "No active kagent session yet.", nil
		}
		force := strings.EqualFold(arg, "--force") || strings.EqualFold(arg, "force")
		sess, err := s.cfg.Backend.DeleteSession(ctx, st.kagentSessionID, force)
		if err != nil {
			return true, "", err
		}
		return true, fmt.Sprintf("Deleted session `%s` (state: `%s`).", sess.ID, kagent.RuntimeStateName(sess.State)), nil
	}

	return false, "", nil
}

func (s *Server) emitAvailableCommands(sessionID string) {
	s.emitSessionUpdate(sessionID, AvailableCommandsUpdate{
		SessionUpdate: UpdateAvailableCommandsUpdate,
		AvailableCommands: []AvailableCommand{
			{Name: "agents", Description: "List kagent agents available to your identity"},
			{Name: "sessions", Description: "List your kagent sessions"},
			{Name: "status", Description: "Show the current kagent session status"},
			{Name: "rename", Description: "Rename the current kagent session", Input: &AvailableCommandInput{Hint: "new session title"}},
			{Name: "revert", Description: "Revert a crashed kagent session to its last snapshot"},
			{Name: "delete", Description: "Delete the current kagent session (pass --force to cancel active turns)"},
		},
	})
}

// --- History replay & live turn streaming ---

func (s *Server) replayTasks(acpID string, tasks []*kagent.Task) {
	seenMessages := make(map[string]struct{})
	for _, task := range tasks {
		if task == nil {
			continue
		}
		for _, msg := range task.History {
			if msg == nil {
				continue
			}
			if msg.MessageID != "" {
				if _, dup := seenMessages[msg.MessageID]; dup {
					continue
				}
				seenMessages[msg.MessageID] = struct{}{}
			}
			isUser := strings.EqualFold(msg.Role, "ROLE_USER") || strings.EqualFold(msg.Role, "user")
			for _, p := range msg.Parts {
				if p.Text == "" {
					continue
				}
				if isUser {
					s.emitTextChunk(acpID, UpdateUserMessageChunk, p.Text)
				} else if p.IsThought() {
					s.emitTextChunk(acpID, UpdateAgentThoughtChunk, p.Text)
				} else {
					s.emitTextChunk(acpID, UpdateAgentMessageChunk, p.Text)
				}
			}
		}

		emitter := newTurnEmitter(s, acpID)
		emitter.applyFinalTask(task)
	}
}

type turnEmitter struct {
	s             *Server
	sessionID     string
	artifactText  map[string]string
	toolStarted   map[string]bool
	toolCompleted map[string]bool
	emittedText   bool
}

func newTurnEmitter(s *Server, sessionID string) *turnEmitter {
	return &turnEmitter{
		s:             s,
		sessionID:     sessionID,
		artifactText:  make(map[string]string),
		toolStarted:   make(map[string]bool),
		toolCompleted: make(map[string]bool),
	}
}

func (e *turnEmitter) onEvent(ev kagent.StreamEvent) {
	switch {
	case ev.ArtifactUpdate != nil && ev.ArtifactUpdate.Artifact != nil:
		e.applyArtifact(ev.ArtifactUpdate.Artifact, ev.ArtifactUpdate.Append)
	case ev.Task != nil:
		for _, a := range ev.Task.Artifacts {
			if a != nil {
				e.applyArtifact(a, false)
			}
		}
	case ev.StatusUpdate != nil && ev.StatusUpdate.Status.Message != nil:
		e.applyUsage(ev.StatusUpdate.Status.Message.Metadata)
	}
}

func (e *turnEmitter) applyFinalTask(task *kagent.Task) {
	if task == nil {
		return
	}
	for _, a := range task.Artifacts {
		if a != nil {
			e.applyArtifact(a, false)
		}
	}
	if task.Status.Message != nil {
		e.applyUsage(task.Status.Message.Metadata)
	}
	// If no assistant artifact text was emitted, fall back to final status message text.
	if !e.emittedText && task.Status.Message != nil && task.Status.State == kagent.StateCompleted {
		for _, p := range task.Status.Message.Parts {
			if strings.TrimSpace(p.Text) != "" {
				e.emittedText = true
				e.s.emitTextChunk(e.sessionID, UpdateAgentMessageChunk, p.Text)
			}
		}
	}
}

func (e *turnEmitter) applyArtifact(a *kagent.Artifact, appendMode bool) {
	var textBuf strings.Builder
	var thoughtBuf strings.Builder

	for _, p := range a.Parts {
		partType, _ := p.Metadata[kagent.PartTypeKey].(string)
		switch partType {
		case kagent.PartToolCall:
			e.emitToolCall(p)
			continue
		case kagent.PartToolResponse:
			e.emitToolResult(p)
			continue
		}
		if p.Text != "" {
			if p.IsThought() {
				thoughtBuf.WriteString(p.Text)
			} else {
				textBuf.WriteString(p.Text)
			}
		}
	}

	if thoughtBuf.Len() > 0 {
		key := a.ArtifactID + ":thought"
		e.emitDelta(key, UpdateAgentThoughtChunk, thoughtBuf.String(), appendMode)
	}
	if textBuf.Len() > 0 {
		key := a.ArtifactID + ":text"
		if e.emitDelta(key, UpdateAgentMessageChunk, textBuf.String(), appendMode) {
			e.emittedText = true
		}
	}
}

func (e *turnEmitter) emitDelta(key, updateType, incoming string, appendMode bool) bool {
	prev := e.artifactText[key]
	if appendMode {
		e.artifactText[key] = prev + incoming
		e.s.emitTextChunk(e.sessionID, updateType, incoming)
		return true
	}
	if incoming == prev {
		return false
	}
	var delta string
	if strings.HasPrefix(incoming, prev) {
		delta = incoming[len(prev):]
	} else {
		delta = incoming
	}
	e.artifactText[key] = incoming
	if delta == "" {
		return false
	}
	e.s.emitTextChunk(e.sessionID, updateType, delta)
	return true
}

func (e *turnEmitter) emitToolCall(p kagent.Part) {
	data, _ := p.Data.(map[string]any)
	if data == nil {
		return
	}
	id, _ := data["id"].(string)
	name, _ := data["name"].(string)
	if id == "" {
		id = uuid.NewString()
	}
	if e.toolStarted[id] {
		return
	}
	e.toolStarted[id] = true
	if name == "" {
		name = "tool"
	}
	e.s.emitSessionUpdate(e.sessionID, ToolCallUpdate{
		SessionUpdate: UpdateToolCall,
		ToolCallID:    id,
		Title:         name,
		Kind:          inferToolKind(name),
		Status:        "in_progress",
		RawInput:      data["args"],
	})
}

func (e *turnEmitter) emitToolResult(p kagent.Part) {
	data, _ := p.Data.(map[string]any)
	if data == nil {
		return
	}
	id, _ := data["id"].(string)
	if id == "" || e.toolCompleted[id] {
		return
	}
	e.toolCompleted[id] = true
	status := "completed"
	if isErr, _ := data["is_error"].(bool); isErr {
		status = "failed"
	}
	resp := data["response"]
	var content []ToolCallContent
	if resp != nil {
		if str, ok := resp.(string); ok {
			content = []ToolCallContent{{Type: "content", Content: ContentBlock{Type: "text", Text: str}}}
		} else if encoded, err := json.Marshal(resp); err == nil {
			content = []ToolCallContent{{Type: "content", Content: ContentBlock{Type: "text", Text: string(encoded)}}}
		}
	}
	e.s.emitSessionUpdate(e.sessionID, ToolCallUpdate{
		SessionUpdate: UpdateToolCallUpdate,
		ToolCallID:    id,
		Status:        status,
		RawOutput:     resp,
		Content:       content,
	})
}

func (e *turnEmitter) applyUsage(meta map[string]any) {
	if meta == nil {
		return
	}
	usage, _ := meta[kagent.UsageMetadataKey].(map[string]any)
	if usage == nil {
		return
	}
	total := intFromAny(usage["totalTokenCount"])
	if total == 0 {
		total = intFromAny(usage["inputTokens"]) + intFromAny(usage["outputTokens"])
	}
	if total <= 0 {
		return
	}
	e.s.emitSessionUpdate(e.sessionID, UsageUpdate{
		SessionUpdate: UpdateUsageUpdate,
		Used:          total,
		Size:          200000,
	})
}

// --- Helpers ---

func (s *Server) listSortedAgents(ctx context.Context) ([]kagent.Agent, error) {
	agents, err := s.cfg.Backend.ListAgents(ctx, s.cfg.Namespace)
	if err != nil {
		return nil, err
	}
	sort.Slice(agents, func(i, j int) bool {
		return agents[i].Ref.ID() < agents[j].Ref.ID()
	})
	return agents, nil
}

func selectAgent(agents []kagent.Agent, requested, defaultAgent string) kagent.Agent {
	find := func(id string) (kagent.Agent, bool) {
		id = strings.TrimSpace(id)
		if id == "" {
			return kagent.Agent{}, false
		}
		for _, a := range agents {
			if a.Ref.ID() == id {
				return a, true
			}
		}
		return kagent.Agent{}, false
	}
	if a, ok := find(requested); ok {
		return a
	}
	if a, ok := find(defaultAgent); ok {
		return a
	}
	for _, a := range agents {
		if a.Ready {
			return a
		}
	}
	return agents[0]
}

func buildModelMetadata(agents []kagent.Agent, selected kagent.AgentRef) (*SessionModelState, []SessionConfigOption) {
	models := make([]ModelInfo, 0, len(agents))
	opts := make([]SessionConfigSelectOption, 0, len(agents))
	foundSelected := false
	selectedID := selected.ID()
	for _, a := range agents {
		id := a.Ref.ID()
		if id == selectedID {
			foundSelected = true
		}
		models = append(models, ModelInfo{
			ModelID:     id,
			Name:        id,
			Description: a.Description,
		})
		opts = append(opts, SessionConfigSelectOption{
			Value:       id,
			Name:        id,
			Description: a.Description,
		})
	}
	if !foundSelected && selectedID != "" {
		models = append([]ModelInfo{{ModelID: selectedID, Name: selectedID}}, models...)
		opts = append([]SessionConfigSelectOption{{Value: selectedID, Name: selectedID}}, opts...)
	}
	return &SessionModelState{
			AvailableModels: models,
			CurrentModelID:  selectedID,
		}, []SessionConfigOption{
			{
				ID:           ConfigIDModel,
				Name:         "Agent",
				Description:  "Target kagent Agent (namespace/name)",
				Category:     "model",
				Type:         "select",
				CurrentValue: selectedID,
				Options:      opts,
			},
		}
}

func buildA2AParts(blocks []ContentBlock) ([]kagent.Part, string) {
	var textParts []string
	var imageParts []kagent.Part
	for _, b := range blocks {
		switch b.Type {
		case "text":
			if b.Text != "" {
				textParts = append(textParts, b.Text)
			}
		case "image":
			if b.Data != "" {
				raw, err := base64.StdEncoding.DecodeString(b.Data)
				if err == nil && len(raw) > 0 {
					mime := b.MimeType
					if mime == "" {
						mime = "image/png"
					}
					imageParts = append(imageParts, kagent.Part{Raw: raw, MediaType: mime, Filename: b.Name})
				}
			}
		case "resource":
			if b.Resource != nil && b.Resource.Text != "" {
				label := b.Resource.URI
				if label == "" {
					label = "resource"
				}
				textParts = append(textParts, fmt.Sprintf("[%s]\n%s", label, b.Resource.Text))
			}
		case "resource_link":
			if b.URI != "" {
				snippet := b.URI
				if b.Name != "" {
					snippet = fmt.Sprintf("[%s](%s)", b.Name, b.URI)
				}
				textParts = append(textParts, snippet)
			}
		}
	}
	// kagent's harness runtime requires a single text part first, followed only
	// by raw image parts. Merge all text/resource blocks into one part.
	combined := strings.Join(textParts, "\n\n")
	parts := make([]kagent.Part, 0, 1+len(imageParts))
	if combined != "" {
		parts = append(parts, kagent.Part{Text: combined})
	}
	parts = append(parts, imageParts...)
	return parts, combined
}

func extractUserText(prompt string) string {
	const openTag = "<user_request>"
	const closeTag = "</user_request>"
	if start := strings.Index(prompt, openTag); start >= 0 {
		rest := prompt[start+len(openTag):]
		if end := strings.Index(rest, closeTag); end >= 0 {
			if inner := strings.TrimSpace(rest[:end]); inner != "" {
				return inner
			}
		}
	}
	return strings.TrimSpace(prompt)
}

func deriveSessionTitle(prompt string) string {
	line := extractUserText(prompt)
	if idx := strings.IndexAny(line, "\r\n"); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	runes := []rune(line)
	if len(runes) > 80 {
		line = strings.TrimSpace(string(runes[:79])) + "…"
	}
	return line
}

func sessionTimestamp(sess *kagent.Session) time.Time {
	if !sess.UpdatedAt.IsZero() {
		return sess.UpdatedAt
	}
	return sess.CreatedAt
}

func taskStatusText(task *kagent.Task) string {
	if task == nil || task.Status.Message == nil {
		return ""
	}
	var out []string
	for _, p := range task.Status.Message.Parts {
		if strings.TrimSpace(p.Text) != "" {
			out = append(out, p.Text)
		}
	}
	return strings.Join(out, "\n")
}

func inferToolKind(name string) string {
	lower := strings.ToLower(name)
	switch {
	case strings.Contains(lower, "bash"), strings.Contains(lower, "exec"), strings.Contains(lower, "shell"), strings.Contains(lower, "command"):
		return "execute"
	case strings.Contains(lower, "read"), strings.Contains(lower, "get"), strings.Contains(lower, "list"):
		return "read"
	case strings.Contains(lower, "edit"), strings.Contains(lower, "write"), strings.Contains(lower, "patch"):
		return "edit"
	case strings.Contains(lower, "search"), strings.Contains(lower, "grep"), strings.Contains(lower, "find"):
		return "search"
	default:
		return "other"
	}
}

func intFromAny(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	default:
		return 0
	}
}

// --- Local session ID map persistence ---

func (s *Server) resolveKagentSessionID(acpID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if mapped, ok := s.sessionMap[acpID]; ok && mapped != "" {
		return mapped
	}
	return acpID
}

func (s *Server) loadStateFile() {
	path := strings.TrimSpace(s.cfg.StateFile)
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var m map[string]string
	if json.Unmarshal(raw, &m) == nil && m != nil {
		s.sessionMap = m
	}
}

func (s *Server) saveStateFile() {
	path := strings.TrimSpace(s.cfg.StateFile)
	if path == "" {
		return
	}
	s.mu.Lock()
	snapshot := make(map[string]string, len(s.sessionMap))
	for k, v := range s.sessionMap {
		snapshot[k] = v
	}
	s.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return
	}
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return
	}
	tmp := path + ".tmp"
	if os.WriteFile(tmp, data, 0o600) == nil {
		_ = os.Rename(tmp, path)
	}
}

// --- JSON-RPC stdio writers ---

func (s *Server) writeJSON(v any) {
	encoded, err := json.Marshal(v)
	if err != nil {
		fmt.Fprintf(s.errOut, "kagent-acp: marshal json: %v\n", err)
		return
	}
	encoded = append(encoded, '\n')
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.out.Write(encoded); err != nil {
		fmt.Fprintf(s.errOut, "kagent-acp: write stdout: %v\n", err)
	}
}

func (s *Server) writeResult(id json.RawMessage, result any) {
	s.writeJSON(Response{
		JSONRPC: JSONRPCVersion,
		ID:      id,
		Result:  result,
	})
}

func (s *Server) writeError(id json.RawMessage, code int, message string) {
	s.writeJSON(Response{
		JSONRPC: JSONRPCVersion,
		ID:      id,
		Error: &RPCError{
			Code:    code,
			Message: message,
		},
	})
}

func (s *Server) emitSessionUpdate(sessionID string, update any) {
	s.writeJSON(Notification{
		JSONRPC: JSONRPCVersion,
		Method:  MethodSessionUpdate,
		Params: SessionUpdateParams{
			SessionID: sessionID,
			Update:    update,
		},
	})
}

func (s *Server) emitTextChunk(sessionID, updateType, text string) {
	s.emitSessionUpdate(sessionID, MessageChunkUpdate{
		SessionUpdate: updateType,
		Content: ContentBlock{
			Type: "text",
			Text: text,
		},
	})
}
