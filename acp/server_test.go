package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jomcgi/kagent-acp/kagent"
)

type fakeBackend struct {
	mu       sync.Mutex
	agents   []kagent.Agent
	sessions map[string]*kagent.Session
	tasks    map[string][]*kagent.Task
	canceled []string
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		agents: []kagent.Agent{
			{Ref: kagent.AgentRef{Namespace: "kagent", Name: "k8s-agent"}, Description: "Cluster helper", Ready: true},
			{Ref: kagent.AgentRef{Namespace: "dev", Name: "coder"}, Description: "Coding agent", Ready: true},
		},
		sessions: make(map[string]*kagent.Session),
		tasks:    make(map[string][]*kagent.Task),
	}
}

func (f *fakeBackend) ListAgents(_ context.Context, ns string) ([]kagent.Agent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ns == "" {
		return append([]kagent.Agent(nil), f.agents...), nil
	}
	var out []kagent.Agent
	for _, a := range f.agents {
		if a.Ref.Namespace == ns {
			out = append(out, a)
		}
	}
	return out, nil
}

func (f *fakeBackend) CreateSession(_ context.Context, agent kagent.AgentRef, reqID, name string) (*kagent.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := "kagent-sess-" + reqID[:8]
	now := time.Now().UTC()
	s := &kagent.Session{
		ID:        id,
		ContextID: id,
		Agent:     agent,
		State:     kagent.RuntimeReady,
		Name:      name,
		CreatedAt: now,
		UpdatedAt: now,
	}
	f.sessions[id] = s
	return s, nil
}

func (f *fakeBackend) GetSession(_ context.Context, id string) (*kagent.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		return nil, kagent.ErrSessionNotFound
	}
	return s, nil
}

func (f *fakeBackend) ListSessions(_ context.Context, _ kagent.ListSessionsOptions) ([]*kagent.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*kagent.Session, 0, len(f.sessions))
	for _, s := range f.sessions {
		out = append(out, s)
	}
	return out, nil
}

func (f *fakeBackend) UpdateSessionName(_ context.Context, id, name string) (*kagent.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		return nil, kagent.ErrSessionNotFound
	}
	s.Name = name
	return s, nil
}

func (f *fakeBackend) RevertSession(_ context.Context, id string) (*kagent.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		return nil, kagent.ErrSessionNotFound
	}
	s.State = kagent.RuntimeReady
	return s, nil
}

func (f *fakeBackend) DeleteSession(_ context.Context, id string, _ bool) (*kagent.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sessions[id]
	if !ok {
		return nil, kagent.ErrSessionNotFound
	}
	s.State = kagent.RuntimeDeleted
	return s, nil
}

func (f *fakeBackend) Send(_ context.Context, _ kagent.AgentRef, msg kagent.Message) (*kagent.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := &kagent.Task{
		ID:        "task-1",
		ContextID: msg.ContextID,
		Status:    kagent.TaskStatus{State: kagent.StateWorking},
		History:   []*kagent.Message{&msg},
	}
	f.tasks[msg.ContextID] = append(f.tasks[msg.ContextID], t)
	return t, nil
}

func (f *fakeBackend) Subscribe(_ context.Context, _ kagent.AgentRef, taskID string, onEvent func(kagent.StreamEvent)) (*kagent.Task, error) {
	onEvent(kagent.StreamEvent{
		ArtifactUpdate: &kagent.ArtifactUpdateEvent{
			TaskID: taskID,
			Artifact: &kagent.Artifact{
				ArtifactID: "art-thought",
				Parts: []kagent.Part{
					{Text: "Checking pods...", Metadata: map[string]any{kagent.PartThoughtKey: true}},
				},
			},
		},
	})
	onEvent(kagent.StreamEvent{
		ArtifactUpdate: &kagent.ArtifactUpdateEvent{
			TaskID: taskID,
			Artifact: &kagent.Artifact{
				ArtifactID: "art-tool",
				Parts: []kagent.Part{
					{
						Data:     map[string]any{"id": "tc-1", "name": "kubectl_get", "args": map[string]any{"resource": "pods"}},
						Metadata: map[string]any{kagent.PartTypeKey: kagent.PartToolCall},
					},
				},
			},
		},
	})
	onEvent(kagent.StreamEvent{
		ArtifactUpdate: &kagent.ArtifactUpdateEvent{
			TaskID: taskID,
			Artifact: &kagent.Artifact{
				ArtifactID: "art-tool",
				Parts: []kagent.Part{
					{
						Data:     map[string]any{"id": "tc-1", "response": "all pods Running"},
						Metadata: map[string]any{kagent.PartTypeKey: kagent.PartToolResponse},
					},
				},
			},
		},
	})
	final := &kagent.Task{
		ID:     taskID,
		Status: kagent.TaskStatus{State: kagent.StateCompleted},
		Artifacts: []*kagent.Artifact{
			{ArtifactID: "art-answer", Parts: []kagent.Part{{Text: "All pods are healthy."}}},
		},
	}
	f.mu.Lock()
	for ctxID, list := range f.tasks {
		for _, t := range list {
			if t.ID == taskID {
				t.Status = final.Status
				t.Artifacts = final.Artifacts
				final.ContextID = ctxID
			}
		}
	}
	f.mu.Unlock()
	onEvent(kagent.StreamEvent{Task: final})
	return final, nil
}

func (f *fakeBackend) GetTask(_ context.Context, _ kagent.AgentRef, _ string) (*kagent.Task, error) {
	return &kagent.Task{ID: "task-1", Status: kagent.TaskStatus{State: kagent.StateCompleted}}, nil
}

func (f *fakeBackend) ListTasks(_ context.Context, _ kagent.AgentRef, contextID string) ([]*kagent.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*kagent.Task(nil), f.tasks[contextID]...), nil
}

func (f *fakeBackend) CancelTask(_ context.Context, _ kagent.AgentRef, taskID string) (*kagent.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.canceled = append(f.canceled, taskID)
	return &kagent.Task{ID: taskID, Status: kagent.TaskStatus{State: kagent.StateCanceled}}, nil
}

func TestACPLifecycleNewPromptListLoad(t *testing.T) {
	backend := newFakeBackend()
	stateFile := filepath.Join(t.TempDir(), "sessions.json")

	// Session 1: initialize -> session/new -> session/set_model -> session/prompt -> /status
	var inBuf, outBuf bytes.Buffer
	sendReq := func(id int, method string, params any) {
		req := map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}
		b, _ := json.Marshal(req)
		inBuf.Write(b)
		inBuf.WriteByte('\n')
	}

	sendReq(1, MethodInitialize, map[string]any{"protocolVersion": 1})
	sendReq(2, MethodSessionNew, map[string]any{"cwd": "/work"})

	srv, err := NewServer(Config{
		Backend:   backend,
		StateFile: stateFile,
		In:        &inBuf,
		Out:       &outBuf,
		Err:       &bytes.Buffer{},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Run(context.Background()); err != nil {
		t.Fatalf("Run phase 1: %v", err)
	}

	var sessionID string
	for _, line := range strings.Split(strings.TrimSpace(outBuf.String()), "\n") {
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Result json.RawMessage `json:"result"`
		}
		if json.Unmarshal([]byte(line), &msg) == nil && string(msg.ID) == "2" {
			var res SessionNewResult
			if err := json.Unmarshal(msg.Result, &res); err != nil {
				t.Fatalf("decode SessionNewResult: %v", err)
			}
			sessionID = res.SessionID
			if len(res.Models.AvailableModels) != 2 {
				t.Fatalf("expected 2 models, got %+v", res.Models)
			}
		}
	}
	if sessionID == "" {
		t.Fatalf("missing sessionId in output:\n%s", outBuf.String())
	}

	// Verify probing / session/new created ZERO sessions in kagent yet!
	if len(backend.sessions) != 0 {
		t.Fatalf("session/new must not create orphan kagent sessions, got %d", len(backend.sessions))
	}

	// Phase 2: switch model -> send prompt -> check session/list
	inBuf.Reset()
	outBuf.Reset()
	sendReq(3, MethodSessionSetModel, map[string]any{"sessionId": sessionID, "modelId": "kagent/k8s-agent"})
	sendReq(4, MethodSessionPrompt, map[string]any{
		"sessionId": sessionID,
		"prompt":    []map[string]any{{"type": "text", "text": "Check pod health"}},
	})
	srv.in = &inBuf
	srv.out = &outBuf
	if err := srv.Run(context.Background()); err != nil {
		t.Fatalf("Run phase 2: %v", err)
	}

	outStr := outBuf.String()
	for _, want := range []string{UpdateAgentThoughtChunk, UpdateToolCall, UpdateToolCallUpdate, "All pods are healthy.", `"stopReason":"end_turn"`} {
		if !strings.Contains(outStr, want) {
			t.Errorf("expected %q in output:\n%s", want, outStr)
		}
	}

	// Phase 3: fresh server instance (simulating client restart) loads draft sessionId via StateFile & replays history!
	inBuf.Reset()
	outBuf.Reset()
	sendReq(5, MethodSessionList, map[string]any{"cwd": "/work"})
	sendReq(6, MethodSessionLoad, map[string]any{"sessionId": sessionID, "cwd": "/work"})
	srv2, err := NewServer(Config{
		Backend:   backend,
		StateFile: stateFile,
		In:        &inBuf,
		Out:       &outBuf,
		Err:       &bytes.Buffer{},
	})
	if err != nil {
		t.Fatalf("NewServer 2: %v", err)
	}
	if err := srv2.Run(context.Background()); err != nil {
		t.Fatalf("Run phase 3: %v", err)
	}

	outStr2 := outBuf.String()
	for _, want := range []string{`"Check pod health"`, UpdateUserMessageChunk, `"All pods are healthy."`} {
		if !strings.Contains(outStr2, want) {
			t.Errorf("expected %q in reloaded output:\n%s", want, outStr2)
		}
	}
}

type fakeSignIn struct {
	mu       sync.Mutex
	signedIn bool
	loggedOut bool
}

func (f *fakeSignIn) SignIn(ctx context.Context, prompt kagent.OIDCPromptFunc) error {
	if err := prompt(ctx, "https://auth.example.com/authorize?state=abc", "ABCD-1234"); err != nil {
		return err
	}
	f.mu.Lock()
	f.signedIn = true
	f.mu.Unlock()
	return nil
}

func (f *fakeSignIn) Logout() error {
	f.mu.Lock()
	f.signedIn = false
	f.loggedOut = true
	f.mu.Unlock()
	return nil
}

type authGatedBackend struct {
	*fakeBackend
	signIn *fakeSignIn
}

func (b *authGatedBackend) ListAgents(ctx context.Context, ns string) ([]kagent.Agent, error) {
	b.signIn.mu.Lock()
	ok := b.signIn.signedIn
	b.signIn.mu.Unlock()
	if !ok {
		return nil, kagent.ErrAuthRequired
	}
	return b.fakeBackend.ListAgents(ctx, ns)
}

func TestACPInteractiveSignInElicitationAndLogout(t *testing.T) {
	signIn := &fakeSignIn{}
	backend := &authGatedBackend{fakeBackend: newFakeBackend(), signIn: signIn}

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	srv, err := NewServer(Config{
		Backend: backend,
		SignIn:  signIn,
		In:      inR,
		Out:     outW,
		Err:     &bytes.Buffer{},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- srv.Run(context.Background())
		outW.Close()
	}()

	dec := json.NewDecoder(outR)
	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = inW.Write(append(b, '\n'))
	}

	// 1. initialize advertises oidc authMethod + logout capability.
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 1, "method": MethodInitialize, "params": map[string]any{"protocolVersion": 1}})
	var r1 struct {
		Result InitializeResult `json:"result"`
	}
	if err := dec.Decode(&r1); err != nil {
		t.Fatalf("decode init: %v", err)
	}
	if len(r1.Result.AuthMethods) != 1 || r1.Result.AuthMethods[0].ID != "oidc" || r1.Result.AgentCapabilities.Auth == nil {
		t.Fatalf("unexpected init auth capabilities: %+v", r1.Result)
	}

	// 2. session/new before sign-in must return ACP -32000 (auth required).
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 2, "method": MethodSessionNew, "params": map[string]any{}})
	var r2 Response
	if err := dec.Decode(&r2); err != nil {
		t.Fatalf("decode session/new err: %v", err)
	}
	if r2.Error == nil || r2.Error.Code != ErrCodeAuthRequired {
		t.Fatalf("expected -32000 auth required, got %+v", r2.Error)
	}

	// 3. authenticate triggers elicitation/create (mode=url) -> client accepts -> elicitation/complete + authenticate ok.
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 3, "method": MethodAuthenticate, "params": map[string]any{"methodId": "oidc"}})
	var elicReq struct {
		ID     string                     `json:"id"`
		Method string                     `json:"method"`
		Params ElicitationCreateURLParams `json:"params"`
	}
	if err := dec.Decode(&elicReq); err != nil {
		t.Fatalf("decode elicitation/create: %v", err)
	}
	if elicReq.Method != MethodElicitationCreate || elicReq.Params.Mode != "url" || !strings.Contains(elicReq.Params.URL, "auth.example.com") {
		t.Fatalf("unexpected elicitation request: %+v", elicReq)
	}
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": elicReq.ID, "result": map[string]any{"action": "accept"}})

	// Expect elicitation/complete notification and authenticate response (in order).
	var notif Notification
	if err := dec.Decode(&notif); err != nil || notif.Method != MethodElicitationComplete {
		t.Fatalf("expected elicitation/complete, got %+v err=%v", notif, err)
	}
	var authResp Response
	if err := dec.Decode(&authResp); err != nil || authResp.Error != nil {
		t.Fatalf("expected authenticate success, got %+v err=%v", authResp, err)
	}

	// 4. session/new now succeeds!
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 4, "method": MethodSessionNew, "params": map[string]any{}})
	var r4 Response
	if err := dec.Decode(&r4); err != nil || r4.Error != nil {
		t.Fatalf("expected session/new success after auth, got %+v err=%v", r4, err)
	}
	// Drain available_commands_update notification.
	var cmdNotif Notification
	_ = dec.Decode(&cmdNotif)

	// 5. logout clears auth state.
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 5, "method": MethodLogout, "params": map[string]any{}})
	var r5 Response
	if err := dec.Decode(&r5); err != nil || r5.Error != nil || !signIn.loggedOut {
		t.Fatalf("expected logout success, got %+v loggedOut=%v err=%v", r5, signIn.loggedOut, err)
	}

	inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("Run exited with error: %v", err)
	}
}

func TestBuildA2APartsMergesTextBeforeImages(t *testing.T) {
	parts, plain := buildA2AParts([]ContentBlock{
		{Type: "text", Text: "system instructions"},
		{Type: "image", Data: "iVBORw0KGgo=", MimeType: "image/png", Name: "shot.png"},
		{Type: "text", Text: "user question"},
		{Type: "resource_link", URI: "https://example.com", Name: "doc"},
	})
	if len(parts) != 2 {
		t.Fatalf("expected 2 parts (1 merged text + 1 image), got %d: %+v", len(parts), parts)
	}
	if parts[0].Text == "" || len(parts[0].Raw) != 0 {
		t.Fatalf("parts[0] must be merged text part, got %+v", parts[0])
	}
	if !strings.Contains(parts[0].Text, "system instructions") || !strings.Contains(parts[0].Text, "user question") || !strings.Contains(parts[0].Text, "[doc](https://example.com)") {
		t.Fatalf("merged text missing blocks: %q", parts[0].Text)
	}
	if plain != parts[0].Text {
		t.Fatalf("plain text mismatch: %q != %q", plain, parts[0].Text)
	}
	if len(parts[1].Raw) == 0 || parts[1].MediaType != "image/png" {
		t.Fatalf("parts[1] must be raw image part, got %+v", parts[1])
	}
}

func TestACPUnconfiguredInitializeAdvertisesTerminalSetupAndRequiresAuth(t *testing.T) {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	srv, err := NewServer(Config{
		Backend: UnconfiguredBackend{},
		Version: "0.2.0",
		In:      inR,
		Out:     outW,
		Err:     &bytes.Buffer{},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- srv.Run(context.Background())
		outW.Close()
	}()

	dec := json.NewDecoder(outR)
	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = inW.Write(append(b, '\n'))
	}

	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 1, "method": MethodInitialize, "params": map[string]any{"protocolVersion": 1}})
	var r1 struct {
		Result InitializeResult `json:"result"`
	}
	if err := dec.Decode(&r1); err != nil {
		t.Fatalf("decode init: %v", err)
	}
	if len(r1.Result.AuthMethods) != 1 {
		t.Fatalf("expected 1 terminal auth method, got %+v", r1.Result.AuthMethods)
	}
	m := r1.Result.AuthMethods[0]
	if m.ID != "setup" || m.Type != "terminal" || len(m.Args) != 1 || m.Args[0] != "--setup" {
		t.Fatalf("unexpected terminal auth method: %+v", m)
	}

	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 2, "method": MethodSessionNew, "params": map[string]any{}})
	var r2 Response
	if err := dec.Decode(&r2); err != nil {
		t.Fatalf("decode session/new err: %v", err)
	}
	if r2.Error == nil || r2.Error.Code != ErrCodeAuthRequired {
		t.Fatalf("expected -32000 auth required, got %+v", r2.Error)
	}

	inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("Run exited with error: %v", err)
	}
}
