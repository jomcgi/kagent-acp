package kagent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestAuthProviderTokenCmdExecCredentialAndPlain(t *testing.T) {
	// 1. Kubernetes ExecCredential JSON
	exp := time.Now().Add(10 * time.Minute).UTC().Format(time.RFC3339)
	cmd := fmt.Sprintf(`printf '{"apiVersion":"client.authentication.k8s.io/v1","kind":"ExecCredential","status":{"token":"exec-tok-123","expirationTimestamp":"%s"}}'`, exp)
	auth := NewAuthProvider(AuthConfig{TokenCmd: cmd})
	tok, err := auth.BearerToken(context.Background())
	if err != nil {
		t.Fatalf("BearerToken(ExecCredential): %v", err)
	}
	if tok != "exec-tok-123" {
		t.Fatalf("token = %q, want exec-tok-123", tok)
	}

	// 2. Plain token stdout
	auth2 := NewAuthProvider(AuthConfig{TokenCmd: `echo "plain-tok-456"`})
	tok2, err := auth2.BearerToken(context.Background())
	if err != nil {
		t.Fatalf("BearerToken(plain): %v", err)
	}
	if tok2 != "plain-tok-456" {
		t.Fatalf("token = %q, want plain-tok-456", tok2)
	}
}

func TestDecodeListAgentsAndSessionsWire(t *testing.T) {
	// Build a synthetic kagent.api.v1.ListAgentsResponse with one Agent CR.
	obj, err := structpb.NewStruct(map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"inline": map[string]any{
					"description": "Helps debug Kubernetes clusters",
				},
			},
		},
		"status": map[string]any{
			"conditions": []any{
				map[string]any{"type": "Ready", "status": "True"},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewStruct: %v", err)
	}
	objBytes, err := proto.Marshal(obj)
	if err != nil {
		t.Fatalf("Marshal Struct: %v", err)
	}

	var structured []byte
	structured = appendStringField(structured, 1, "api.kagent.dev/v1alpha3")
	structured = appendStringField(structured, 2, "Agent")
	structured = appendBytesField(structured, 3, objBytes)

	var agentMsg []byte
	agentMsg = appendBytesField(agentMsg, 1, encodeResourceRef(AgentRef{Namespace: "kagent", Name: "k8s-agent"}))
	agentMsg = appendBytesField(agentMsg, 2, structured)

	var listResp []byte
	listResp = appendBytesField(listResp, 1, agentMsg)

	agents, next, err := decodeListAgentsResponse(listResp)
	if err != nil {
		t.Fatalf("decodeListAgentsResponse: %v", err)
	}
	if next != "" || len(agents) != 1 {
		t.Fatalf("got agents=%+v next=%q", agents, next)
	}
	if agents[0].Ref.ID() != "kagent/k8s-agent" || agents[0].Description != "Helps debug Kubernetes clusters" || !agents[0].Ready {
		t.Fatalf("unexpected decoded agent: %+v", agents[0])
	}

	// Build a synthetic kagent.api.v1.Session envelope.
	var provenance []byte
	provenance = appendBytesField(provenance, 1, encodeResourceRef(AgentRef{Namespace: "kagent", Name: "k8s-agent"}))
	var sessMsg []byte
	sessMsg = appendStringField(sessMsg, 1, "sess-uuid-1")
	sessMsg = appendStringField(sessMsg, 2, "user:joe")
	sessMsg = protowire.AppendTag(sessMsg, 7, protowire.VarintType)
	sessMsg = protowire.AppendVarint(sessMsg, RuntimeReady)
	sessMsg = appendStringField(sessMsg, 13, "Debug ingress")
	sessMsg = appendBytesField(sessMsg, 15, provenance)

	var env []byte
	env = appendBytesField(env, 1, sessMsg)
	sess, err := decodeSessionEnvelope(env)
	if err != nil {
		t.Fatalf("decodeSessionEnvelope: %v", err)
	}
	if sess.ID != "sess-uuid-1" || sess.Agent.ID() != "kagent/k8s-agent" || sess.State != RuntimeReady || sess.Name != "Debug ingress" || sess.ContextID != "sess-uuid-1" {
		t.Fatalf("unexpected decoded session: %+v", sess)
	}
}

func TestA2ASendAndSubscribeSSE(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/agents/kagent/k8s-agent" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("A2A-Version") != "1.0" || r.Header.Get("Authorization") != "Bearer tok-test" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req a2aRPCRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		switch req.Method {
		case "SendMessage":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"task": map[string]any{
						"id":        "task-1",
						"contextId": "sess-1",
						"status":    map[string]any{"state": StateWorking},
					},
				},
			})
		case "SubscribeToTask":
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			events := []map[string]any{
				{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"artifactUpdate": map[string]any{
							"taskId": "task-1",
							"artifact": map[string]any{
								"artifactId": "a1",
								"parts":      []map[string]any{{"text": "Hello "}},
							},
						},
					},
				},
				{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"artifactUpdate": map[string]any{
							"taskId": "task-1",
							"append": true,
							"artifact": map[string]any{
								"artifactId": "a1",
								"parts":      []map[string]any{{"text": "world!"}},
							},
						},
					},
				},
				{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"task": map[string]any{
							"id":        "task-1",
							"contextId": "sess-1",
							"status":    map[string]any{"state": StateCompleted},
							"artifacts": []map[string]any{
								{
									"artifactId": "a1",
									"parts":      []map[string]any{{"text": "Hello world!"}},
								},
							},
						},
					},
				},
			}
			for _, ev := range events {
				b, _ := json.Marshal(ev)
				fmt.Fprintf(w, "data: %s\n\n", b)
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}))
	defer srv.Close()

	a2a := &A2A{
		BaseURL: srv.URL,
		Auth:    NewAuthProvider(AuthConfig{Token: "tok-test"}),
	}
	agent := AgentRef{Namespace: "kagent", Name: "k8s-agent"}
	task, err := a2a.Send(context.Background(), agent, Message{
		MessageID: "m1",
		ContextID: "sess-1",
		Parts:     []Part{{Text: "hi"}},
	})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if task.ID != "task-1" {
		t.Fatalf("task.ID = %q", task.ID)
	}

	var chunks []string
	finalTask, err := a2a.Subscribe(context.Background(), agent, task.ID, func(ev StreamEvent) {
		if ev.ArtifactUpdate != nil && ev.ArtifactUpdate.Artifact != nil {
			for _, p := range ev.ArtifactUpdate.Artifact.Parts {
				chunks = append(chunks, p.Text)
			}
		}
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if finalTask.Status.State != StateCompleted {
		t.Fatalf("final state = %q", finalTask.Status.State)
	}
	if strings.Join(chunks, "") != "Hello world!" {
		t.Fatalf("streamed chunks = %q", strings.Join(chunks, ""))
	}
}
