// Package acp implements a standard Agent Client Protocol (ACP) JSON-RPC 2.0
// stdio server backed directly by upstream kagent.
package acp

import "encoding/json"

// JSON-RPC 2.0 constants and standard error codes.
const (
	JSONRPCVersion = "2.0"

	ErrCodeParseError     = -32700
	ErrCodeInvalidRequest = -32600
	ErrCodeMethodNotFound = -32601
	ErrCodeInvalidParams  = -32602
	ErrCodeInternalError  = -32603
	ErrCodeAuthRequired   = -32000
	ErrCodeServerError    = -32001
)

// ACP protocol constants.
const (
	ProtocolVersion = 1

	AgentName  = "kagent"
	AgentTitle = "kagent"

	ConfigIDModel = "model"
)

// ACP JSON-RPC method names.
const (
	MethodInitialize             = "initialize"
	MethodAuthenticate           = "authenticate"
	MethodLogout                 = "logout"
	MethodAuthLogout             = "auth/logout"
	MethodElicitationCreate      = "elicitation/create"
	MethodElicitationComplete    = "elicitation/complete"
	MethodSessionNew             = "session/new"
	MethodSessionList            = "session/list"
	MethodSessionLoad            = "session/load"
	MethodSessionResume          = "session/resume"
	MethodSessionPrompt          = "session/prompt"
	MethodSessionCancel          = "session/cancel"
	MethodSessionSetModel        = "session/set_model"
	MethodSessionSetConfigOption = "session/set_config_option"
	MethodSessionUpdate          = "session/update"
)

// ACP session/update discriminator values.
const (
	UpdateAgentMessageChunk       = "agent_message_chunk"
	UpdateAgentThoughtChunk       = "agent_thought_chunk"
	UpdateUserMessageChunk        = "user_message_chunk"
	UpdateToolCall                = "tool_call"
	UpdateToolCallUpdate          = "tool_call_update"
	UpdateAvailableCommandsUpdate = "available_commands_update"
	UpdateUsageUpdate             = "usage_update"
	UpdateConfigOptionUpdate      = "config_option_update"
)

// Request is an incoming JSON-RPC 2.0 request or notification.
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// IsNotification reports whether the message has no JSON-RPC id.
func (r *Request) IsNotification() bool {
	return len(r.ID) == 0
}

// Response is an outgoing JSON-RPC 2.0 response.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// Notification is an outgoing JSON-RPC 2.0 notification.
type Notification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

// RPCError is a JSON-RPC 2.0 error payload.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (e *RPCError) Error() string { return e.Message }

// EmptyObject marshals as `{}`.
type EmptyObject struct{}

// Implementation identifies an ACP client or agent.
type Implementation struct {
	Name    string `json:"name"`
	Title   string `json:"title,omitempty"`
	Version string `json:"version"`
}

// InitializeParams are the parameters for initialize.
type InitializeParams struct {
	ProtocolVersion    int             `json:"protocolVersion"`
	ClientCapabilities json.RawMessage `json:"clientCapabilities,omitempty"`
	ClientInfo         *Implementation `json:"clientInfo,omitempty"`
}

// SessionCapabilities advertises supported session operations.
type SessionCapabilities struct {
	List   *EmptyObject `json:"list,omitempty"`
	Resume *EmptyObject `json:"resume,omitempty"`
}

// PromptCapabilities advertises supported prompt content types.
type PromptCapabilities struct {
	Image           bool `json:"image,omitempty"`
	Audio           bool `json:"audio,omitempty"`
	EmbeddedContext bool `json:"embeddedContext,omitempty"`
}

// AuthCapabilities advertises optional ACP auth capabilities such as logout.
type AuthCapabilities struct {
	Logout *EmptyObject `json:"logout,omitempty"`
}

// AgentCapabilities advertises ACP agent capabilities.
type AgentCapabilities struct {
	LoadSession         bool                 `json:"loadSession"`
	Auth                *AuthCapabilities    `json:"auth,omitempty"`
	SessionCapabilities *SessionCapabilities `json:"sessionCapabilities,omitempty"`
	PromptCapabilities  *PromptCapabilities  `json:"promptCapabilities,omitempty"`
}

// AuthMethod describes an ACP auth method.
type AuthMethod struct {
	ID          string            `json:"id"`
	Type        string            `json:"type,omitempty"`
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Args        []string          `json:"args,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
}

// AuthenticateParams are the parameters for authenticate.
type AuthenticateParams struct {
	MethodID string `json:"methodId"`
}

// OutgoingRequest is a JSON-RPC 2.0 request sent from agent to client (e.g. elicitation/create).
type OutgoingRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      string `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

// ElicitationCreateURLParams asks the ACP client to open a browser sign-in URL.
type ElicitationCreateURLParams struct {
	Mode          string          `json:"mode"`
	ElicitationID string          `json:"elicitationId"`
	URL           string          `json:"url"`
	Message       string          `json:"message"`
	RequestID     json.RawMessage `json:"requestId,omitempty"`
}

// ElicitationCreateResult is returned by the ACP client for elicitation/create.
type ElicitationCreateResult struct {
	Action string `json:"action"`
}

// ElicitationCompleteParams notifies the ACP client that a URL elicitation finished.
type ElicitationCompleteParams struct {
	ElicitationID string `json:"elicitationId"`
}

// InitializeResult is returned by initialize.
type InitializeResult struct {
	ProtocolVersion   int               `json:"protocolVersion"`
	AgentInfo         Implementation    `json:"agentInfo"`
	AgentCapabilities AgentCapabilities `json:"agentCapabilities"`
	AuthMethods       []AuthMethod      `json:"authMethods"`
}

// ModelInfo describes one selectable kagent Agent exposed as an ACP model.
type ModelInfo struct {
	ModelID     string `json:"modelId"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// SessionModelState reports available models and the active model.
type SessionModelState struct {
	AvailableModels []ModelInfo `json:"availableModels"`
	CurrentModelID  string      `json:"currentModelId"`
}

// SessionConfigSelectOption is one choice in a select config option.
type SessionConfigSelectOption struct {
	Value       string `json:"value"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// SessionConfigOption is a typed session configuration option.
type SessionConfigOption struct {
	ID           string                      `json:"id"`
	Name         string                      `json:"name"`
	Description  string                      `json:"description,omitempty"`
	Category     string                      `json:"category,omitempty"`
	Type         string                      `json:"type"`
	CurrentValue string                      `json:"currentValue"`
	Options      []SessionConfigSelectOption `json:"options"`
}

// SessionNewParams are the parameters for session/new.
type SessionNewParams struct {
	Cwd        string         `json:"cwd,omitempty"`
	MCPServers []any          `json:"mcpServers,omitempty"`
	Model      string         `json:"model,omitempty"`
	Meta       map[string]any `json:"_meta,omitempty"`
}

// SessionNewResult is returned by session/new.
type SessionNewResult struct {
	SessionID     string                `json:"sessionId"`
	Models        *SessionModelState    `json:"models,omitempty"`
	ConfigOptions []SessionConfigOption `json:"configOptions,omitempty"`
}

// SessionListParams are the parameters for session/list.
type SessionListParams struct {
	Cwd    string `json:"cwd,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}

// SessionInfo describes a session returned by session/list.
type SessionInfo struct {
	SessionID string         `json:"sessionId"`
	Cwd       string         `json:"cwd"`
	Title     string         `json:"title,omitempty"`
	UpdatedAt string         `json:"updatedAt,omitempty"`
	Meta      map[string]any `json:"_meta,omitempty"`
}

// SessionListResult is returned by session/list.
type SessionListResult struct {
	Sessions   []SessionInfo `json:"sessions"`
	NextCursor string        `json:"nextCursor,omitempty"`
}

// SessionLoadParams are the parameters for session/load and session/resume.
type SessionLoadParams struct {
	SessionID  string `json:"sessionId"`
	Cwd        string `json:"cwd,omitempty"`
	MCPServers []any  `json:"mcpServers,omitempty"`
}

// SessionLoadResult is returned by session/load and session/resume.
type SessionLoadResult struct {
	Models        *SessionModelState    `json:"models,omitempty"`
	ConfigOptions []SessionConfigOption `json:"configOptions,omitempty"`
}

// SessionSetModelParams are the parameters for session/set_model.
type SessionSetModelParams struct {
	SessionID string `json:"sessionId"`
	ModelID   string `json:"modelId"`
}

// SessionSetConfigOptionParams are the parameters for session/set_config_option.
type SessionSetConfigOptionParams struct {
	SessionID string `json:"sessionId"`
	ConfigID  string `json:"configId"`
	Value     string `json:"value"`
}

// SessionSetConfigOptionResult is returned by session/set_config_option.
type SessionSetConfigOptionResult struct {
	ConfigOptions []SessionConfigOption `json:"configOptions"`
}

// ContentBlock represents an ACP content block.
type ContentBlock struct {
	Type     string            `json:"type"`
	Text     string            `json:"text,omitempty"`
	Data     string            `json:"data,omitempty"`
	MimeType string            `json:"mimeType,omitempty"`
	URI      string            `json:"uri,omitempty"`
	Name     string            `json:"name,omitempty"`
	Resource *EmbeddedResource `json:"resource,omitempty"`
}

// EmbeddedResource carries an inline resource inside a prompt block.
type EmbeddedResource struct {
	URI      string `json:"uri,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
	Text     string `json:"text,omitempty"`
}

// SessionPromptParams are the parameters for session/prompt.
type SessionPromptParams struct {
	SessionID string         `json:"sessionId"`
	Prompt    []ContentBlock `json:"prompt"`
	MessageID string         `json:"messageId,omitempty"`
}

// SessionPromptResult is returned by session/prompt.
type SessionPromptResult struct {
	StopReason string `json:"stopReason"`
}

// SessionCancelParams are the parameters for session/cancel.
type SessionCancelParams struct {
	SessionID string `json:"sessionId"`
}

// SessionUpdateParams wraps one session/update notification payload.
type SessionUpdateParams struct {
	SessionID string `json:"sessionId"`
	Update    any    `json:"update"`
}

// MessageChunkUpdate carries a user, thought, or assistant text chunk.
type MessageChunkUpdate struct {
	SessionUpdate string       `json:"sessionUpdate"`
	Content       ContentBlock `json:"content"`
}

// ToolCallContent wraps tool output text.
type ToolCallContent struct {
	Type    string       `json:"type"`
	Content ContentBlock `json:"content"`
}

// ToolCallUpdate represents tool_call and tool_call_update notifications.
type ToolCallUpdate struct {
	SessionUpdate string            `json:"sessionUpdate"`
	ToolCallID    string            `json:"toolCallId"`
	Title         string            `json:"title,omitempty"`
	Kind          string            `json:"kind,omitempty"`
	Status        string            `json:"status,omitempty"`
	RawInput      any               `json:"rawInput,omitempty"`
	RawOutput     any               `json:"rawOutput,omitempty"`
	Content       []ToolCallContent `json:"content,omitempty"`
}

// AvailableCommandInput describes optional hint text for a slash command.
type AvailableCommandInput struct {
	Hint string `json:"hint"`
}

// AvailableCommand advertises one ACP slash command.
type AvailableCommand struct {
	Name        string                 `json:"name"`
	Description string                 `json:"description"`
	Input       *AvailableCommandInput `json:"input,omitempty"`
}

// AvailableCommandsUpdate advertises slash commands for a session.
type AvailableCommandsUpdate struct {
	SessionUpdate     string             `json:"sessionUpdate"`
	AvailableCommands []AvailableCommand `json:"availableCommands"`
}

// ConfigOptionUpdate notifies the client when config options change.
type ConfigOptionUpdate struct {
	SessionUpdate string                `json:"sessionUpdate"`
	ConfigOptions []SessionConfigOption `json:"configOptions"`
}

// UsageUpdate notifies the client of token consumption.
type UsageUpdate struct {
	SessionUpdate string `json:"sessionUpdate"`
	Used          int    `json:"used"`
	Size          int    `json:"size"`
}
