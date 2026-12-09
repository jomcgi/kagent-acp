package kagent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync/atomic"
	"time"
)

// A2A v1.0 task states.
const (
	StateSubmitted     = "TASK_STATE_SUBMITTED"
	StateWorking       = "TASK_STATE_WORKING"
	StateCompleted     = "TASK_STATE_COMPLETED"
	StateFailed        = "TASK_STATE_FAILED"
	StateCanceled      = "TASK_STATE_CANCELED"
	StateRejected      = "TASK_STATE_REJECTED"
	StateInputRequired = "TASK_STATE_INPUT_REQUIRED"
	StateAuthRequired  = "TASK_STATE_AUTH_REQUIRED"
)

// kagent A2A part metadata conventions.
const (
	PartTypeKey      = "kagent.dev/a2a/part-type"
	PartThoughtKey   = "kagent.dev/a2a/thought"
	PartToolCall     = "function_call"
	PartToolResponse = "function_response"
	UsageMetadataKey = "kagent.dev/a2a/usage"
)

// Terminal reports whether an A2A task state is final.
func Terminal(state string) bool {
	switch state {
	case StateCompleted, StateFailed, StateCanceled, StateRejected:
		return true
	}
	return false
}

// Quiescent reports whether a task is no longer actively executing.
func Quiescent(state string) bool {
	return Terminal(state) || state == StateInputRequired || state == StateAuthRequired
}

// Sentinel A2A errors.
var (
	ErrTaskNotFound = errors.New("kagent: task not found")
	ErrStreamEnded  = errors.New("kagent: task stream ended before task settled")
	ErrStreamIdle   = errors.New("kagent: task stream idle")
)

const (
	defaultHTTPTimeout = 60 * time.Second
	defaultStreamIdle  = 90 * time.Second
	maxResponseBytes   = 32 << 20
)

// Part is one A2A message or artifact content part.
type Part struct {
	Text      string         `json:"text,omitempty"`
	Data      any            `json:"data,omitempty"`
	Raw       []byte         `json:"raw,omitempty"`
	MediaType string         `json:"mediaType,omitempty"`
	Filename  string         `json:"filename,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

// IsThought reports whether this text part represents agent reasoning/thinking.
func (p Part) IsThought() bool {
	if p.Metadata == nil {
		return false
	}
	if b, ok := p.Metadata[PartThoughtKey].(bool); ok && b {
		return true
	}
	if pt, _ := p.Metadata[PartTypeKey].(string); pt == "thought" || pt == "reasoning" {
		return true
	}
	return false
}

// Message is an A2A v1.0 message.
type Message struct {
	MessageID string         `json:"messageId"`
	ContextID string         `json:"contextId,omitempty"`
	TaskID    string         `json:"taskId,omitempty"`
	Role      string         `json:"role"`
	Parts     []Part         `json:"parts"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

// TaskStatus is an A2A task's status snapshot.
type TaskStatus struct {
	State     string   `json:"state"`
	Message   *Message `json:"message,omitempty"`
	Timestamp string   `json:"timestamp,omitempty"`
}

// Artifact is a task output item.
type Artifact struct {
	ArtifactID string         `json:"artifactId"`
	Parts      []Part         `json:"parts"`
	Metadata   map[string]any `json:"metadata,omitempty"`
}

// Task is an A2A v1.0 task.
type Task struct {
	ID        string         `json:"id"`
	ContextID string         `json:"contextId"`
	Status    TaskStatus     `json:"status"`
	History   []*Message     `json:"history,omitempty"`
	Artifacts []*Artifact    `json:"artifacts,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

// TaskPage is a page returned by ListTasks.
type TaskPage struct {
	Tasks         []*Task `json:"tasks"`
	TotalSize     int     `json:"totalSize"`
	PageSize      int     `json:"pageSize"`
	NextPageToken string  `json:"nextPageToken"`
}

// StreamEvent is one event from SubscribeToTask SSE.
type StreamEvent struct {
	Task           *Task                `json:"task,omitempty"`
	StatusUpdate   *StatusUpdateEvent   `json:"statusUpdate,omitempty"`
	ArtifactUpdate *ArtifactUpdateEvent `json:"artifactUpdate,omitempty"`
}

// StatusUpdateEvent carries a task status transition.
type StatusUpdateEvent struct {
	TaskID string     `json:"taskId"`
	Status TaskStatus `json:"status"`
}

// ArtifactUpdateEvent carries an artifact snapshot or appended parts.
type ArtifactUpdateEvent struct {
	TaskID   string    `json:"taskId"`
	Artifact *Artifact `json:"artifact"`
	Append   bool      `json:"append,omitempty"`
}

// A2A calls kagent's public A2A v1.0 gateway (/agents/{namespace}/{name}).
type A2A struct {
	BaseURL    string
	Auth       *AuthProvider
	Transport  http.RoundTripper
	StreamIdle time.Duration

	seq atomic.Int64
}

type a2aRPCRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      string `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type a2aRPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type a2aRPCResponse struct {
	Result json.RawMessage `json:"result"`
	Error  *a2aRPCError    `json:"error"`
}

func (c *A2A) endpoint(agent AgentRef) string {
	return strings.TrimRight(c.BaseURL, "/") + "/agents/" + agent.Namespace + "/" + agent.Name
}

func (c *A2A) nextID() string {
	return fmt.Sprintf("k%d", c.seq.Add(1))
}

func (c *A2A) httpClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: c.Transport,
	}
}

func (c *A2A) call(ctx context.Context, agent AgentRef, method string, params, out any) error {
	body, err := json.Marshal(a2aRPCRequest{
		JSONRPC: "2.0",
		ID:      c.nextID(),
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return err
	}

	doReq := func() (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint(agent), bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("A2A-Version", "1.0")
		if err := c.Auth.ApplyHTTP(ctx, req); err != nil {
			return nil, err
		}
		return c.httpClient(defaultHTTPTimeout).Do(req)
	}

	resp, err := doReq()
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusUnauthorized && c.Auth != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		c.Auth.Invalidate()
		resp, err = doReq()
		if err != nil {
			return err
		}
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return fmt.Errorf("%w: HTTP 401", ErrUnauthorized)
	}
	if resp.StatusCode == http.StatusForbidden {
		return fmt.Errorf("%w: HTTP 403", ErrPermissionDenied)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("kagent A2A %s: HTTP %d: %.200s", method, resp.StatusCode, data)
	}
	if len(data) > maxResponseBytes {
		return fmt.Errorf("kagent A2A %s: response exceeds size budget", method)
	}

	var rpcResp a2aRPCResponse
	if err := json.Unmarshal(data, &rpcResp); err != nil {
		return fmt.Errorf("kagent A2A %s: decode response: %w", method, err)
	}
	if rpcResp.Error != nil {
		if rpcResp.Error.Code == -32001 {
			return fmt.Errorf("%w: %s", ErrTaskNotFound, rpcResp.Error.Message)
		}
		return fmt.Errorf("kagent A2A %s: rpc %d: %s", method, rpcResp.Error.Code, rpcResp.Error.Message)
	}
	if out != nil && len(rpcResp.Result) > 0 {
		return json.Unmarshal(rpcResp.Result, out)
	}
	return nil
}

// Send dispatches a user message to agent and returns the created/updated task immediately.
func (c *A2A) Send(ctx context.Context, agent AgentRef, msg Message) (*Task, error) {
	msg.Role = "ROLE_USER"
	params := map[string]any{
		"message":       msg,
		"configuration": map[string]any{"returnImmediately": true},
	}
	var out struct {
		Task    *Task    `json:"task"`
		Message *Message `json:"message"`
	}
	if err := c.call(ctx, agent, "SendMessage", params, &out); err != nil {
		return nil, err
	}
	if out.Task == nil {
		return nil, errors.New("kagent A2A SendMessage: response contained no task")
	}
	return out.Task, nil
}

// GetTask fetches one task with full history and artifacts.
func (c *A2A) GetTask(ctx context.Context, agent AgentRef, taskID string) (*Task, error) {
	var t Task
	if err := c.call(ctx, agent, "GetTask", map[string]any{"id": taskID}, &t); err != nil {
		return nil, err
	}
	return &t, nil
}

// ListTasks lists tasks for contextID with full history and artifacts.
func (c *A2A) ListTasks(ctx context.Context, agent AgentRef, contextID string) ([]*Task, error) {
	var (
		all       []*Task
		pageToken string
	)
	for page := 0; page < 20; page++ {
		params := map[string]any{
			"pageSize":         100,
			"includeArtifacts": true,
		}
		if contextID != "" {
			params["contextId"] = contextID
		}
		if pageToken != "" {
			params["pageToken"] = pageToken
		}
		var out TaskPage
		if err := c.call(ctx, agent, "ListTasks", params, &out); err != nil {
			return nil, err
		}
		all = append(all, out.Tasks...)
		if out.NextPageToken == "" || len(out.Tasks) == 0 {
			break
		}
		pageToken = out.NextPageToken
	}
	// ListTasks typically returns newest-first; sort chronologically by status timestamp when present.
	sort.SliceStable(all, func(i, j int) bool {
		ti := all[i].Status.Timestamp
		tj := all[j].Status.Timestamp
		if ti == "" || tj == "" || ti == tj {
			return i > j // reverse default newest-first to oldest-first
		}
		return ti < tj
	})
	return all, nil
}

// CancelTask requests cancellation of an active task.
func (c *A2A) CancelTask(ctx context.Context, agent AgentRef, taskID string) (*Task, error) {
	cancelCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var t Task
	if err := c.call(cancelCtx, agent, "CancelTask", map[string]any{"id": taskID}, &t); err != nil {
		return nil, err
	}
	return &t, nil
}

// Subscribe streams task events via SubscribeToTask SSE until the task becomes
// quiescent (terminal or waiting for input) or ctx/idle expires.
func (c *A2A) Subscribe(ctx context.Context, agent AgentRef, taskID string, onEvent func(StreamEvent)) (*Task, error) {
	idle := c.StreamIdle
	if idle <= 0 {
		idle = defaultStreamIdle
	}
	streamCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timer := time.AfterFunc(idle, func() { cancel(ErrStreamIdle) })
	defer timer.Stop()

	body, err := json.Marshal(a2aRPCRequest{
		JSONRPC: "2.0",
		ID:      c.nextID(),
		Method:  "SubscribeToTask",
		Params:  map[string]any{"id": taskID},
	})
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, c.endpoint(agent), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("A2A-Version", "1.0")
	if err := c.Auth.ApplyHTTP(streamCtx, req); err != nil {
		return nil, err
	}

	resp, err := c.httpClient(0).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		if c.Auth != nil {
			c.Auth.Invalidate()
		}
		return nil, fmt.Errorf("%w: HTTP 401", ErrUnauthorized)
	}
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, fmt.Errorf("kagent A2A SubscribeToTask: HTTP %d: %.200s", resp.StatusCode, data)
	}

	media, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	if !strings.EqualFold(strings.TrimSpace(media), "text/event-stream") {
		data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return nil, err
		}
		var r a2aRPCResponse
		if json.Unmarshal(data, &r) == nil && r.Error != nil {
			return nil, fmt.Errorf("kagent A2A SubscribeToTask: rpc %d: %s", r.Error.Code, r.Error.Message)
		}
		return nil, fmt.Errorf("kagent A2A SubscribeToTask: unexpected content-type %q", resp.Header.Get("Content-Type"))
	}

	task, err := readSSETaskStream(&idleReader{r: resp.Body, timer: timer, idle: idle}, onEvent)
	if err != nil && errors.Is(context.Cause(streamCtx), ErrStreamIdle) {
		return nil, ErrStreamIdle
	}
	return task, err
}

type idleReader struct {
	r     io.Reader
	timer *time.Timer
	idle  time.Duration
}

func (r *idleReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.timer.Reset(r.idle)
	}
	return n, err
}

func readSSETaskStream(input io.Reader, onEvent func(StreamEvent)) (*Task, error) {
	r := bufio.NewReader(io.LimitReader(input, maxResponseBytes+1))
	var consumed int
	var data bytes.Buffer

	dispatch := func() (*Task, error) {
		defer data.Reset()
		var resp struct {
			Result *StreamEvent    `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(data.Bytes(), &resp); err != nil {
			return nil, fmt.Errorf("kagent A2A stream: decode event: %w", err)
		}
		if resp.Error != nil {
			var rpcErr a2aRPCError
			if err := json.Unmarshal(resp.Error, &rpcErr); err != nil {
				return nil, errors.New("kagent A2A stream: malformed error")
			}
			return nil, fmt.Errorf("kagent A2A stream: rpc %d: %s", rpcErr.Code, rpcErr.Message)
		}
		if resp.Result == nil {
			return nil, nil
		}
		if onEvent != nil {
			onEvent(*resp.Result)
		}
		if t := resp.Result.Task; t != nil && Quiescent(t.Status.State) {
			return t, nil
		}
		return nil, nil
	}

	for {
		line, err := r.ReadString('\n')
		consumed += len(line)
		if consumed > maxResponseBytes {
			return nil, errors.New("kagent A2A stream: exceeded size budget")
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "" && err == nil && data.Len() > 0:
			if t, derr := dispatch(); t != nil || derr != nil {
				return t, derr
			}
		case strings.HasPrefix(line, "data:"):
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
		if errors.Is(err, io.EOF) {
			if data.Len() > 0 {
				if t, derr := dispatch(); t != nil || derr != nil {
					return t, derr
				}
			}
			return nil, ErrStreamEnded
		}
		if err != nil {
			return nil, err
		}
	}
}
