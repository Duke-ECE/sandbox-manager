package postgrest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func TestWorkspaceHTTPProtocol(t *testing.T) {
	key := sessioncube.WorkspaceKey{DeploymentID: "dev", SessionID: "sess-1", OwnerID: "user-1"}
	state := sessioncube.WorkspaceState{ProviderID: "sb-1", Policy: sessioncube.DefaultLifecyclePolicy(), Lifecycle: sessioncube.LifecycleRecord{Phase: sessioncube.PhaseUnknown, PolicyRevision: "p1", WorkspaceGeneration: 1}}
	row := sessioncube.WorkspaceDocument{WorkspaceKey: key, Revision: 1, State: state}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rest/v1/sandbox_workspace_states" || r.Header.Get("apikey") != "test-service-key" || r.Header.Get("Authorization") != "Bearer test-service-key" {
			t.Error("wrong route or service authentication")
			w.WriteHeader(401)
			return
		}
		switch r.Method {
		case "POST":
			var input sessioncube.WorkspaceDocument
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Error(err)
			}
			if input.Revision != 1 || input.WorkspaceKey != key {
				t.Error("insert must preserve identity and initial revision")
			}
			if strings.Contains(r.Header.Get("Prefer"), "merge-duplicates") {
				t.Error("upsert must never replace another revision")
			}
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode([]sessioncube.WorkspaceDocument{row})
		case "PATCH":
			q := r.URL.Query()
			if q.Get("deployment_id") != "eq.dev" || q.Get("session_id") != "eq.sess-1" || q.Get("owner_id") != "eq.user-1" || q.Get("revision") != "eq.1" {
				t.Error("missing atomic CAS scope")
			}
			var input map[string]json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&input)
			if len(input) != 2 || string(input["revision"]) != "2" || input["state"] == nil {
				t.Error("patch must contain only state and next revision")
			}
			row.Revision = 2
			_ = json.NewEncoder(w).Encode([]sessioncube.WorkspaceDocument{row})
		case "GET":
			q := r.URL.Query()
			if q.Get("deployment_id") != "eq.dev" {
				t.Error("missing deployment scope")
			}
			if q.Get("session_id") == "gt.sess-0" {
				if q.Get("order") != "session_id.asc" || q.Get("limit") != "5" {
					t.Error("missing keyset pagination")
				}
			} else if q.Get("session_id") != "eq.sess-1" || q.Get("owner_id") != "eq.user-1" {
				t.Error("missing owner scope")
			}
			_ = json.NewEncoder(w).Encode([]sessioncube.WorkspaceDocument{row})
		default:
			t.Error("unexpected method")
			w.WriteHeader(405)
		}
	}))
	defer server.Close()
	store, err := NewWorkspaceStore(server.URL, "test-service-key", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	got, err := store.CompareAndSwap(ctx, key, 0, state)
	if err != nil || got.Revision != 1 {
		t.Fatalf("insert: %v", err)
	}
	got, err = store.CompareAndSwap(ctx, key, 1, state)
	if err != nil || got.Revision != 2 {
		t.Fatalf("update: %v", err)
	}
	got, err = store.Load(ctx, key)
	if err != nil || got.Revision != 2 {
		t.Fatalf("read: %v", err)
	}
	rows, err := store.List(ctx, "dev", "sess-0", 5)
	if err != nil || len(rows) != 1 {
		t.Fatalf("list: %v", err)
	}
}

func TestWorkspaceHTTPConflictAndSanitizedErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"stale", 200, "[]", sessioncube.ErrConflict},
		{"duplicate", 409, `{"message":"private database body"}`, sessioncube.ErrConflict},
		{"denied", 401, `{"message":"private database body"}`, sessioncube.ErrUnready},
		{"bad json", 200, "not-json", sessioncube.ErrUnready},
		{"oversized", 200, strings.Repeat("x", 8<<20+1), sessioncube.ErrUnready},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			s, err := NewWorkspaceStore(server.URL, "test-service-key", server.Client())
			if err != nil {
				t.Fatal(err)
			}
			key := sessioncube.WorkspaceKey{DeploymentID: "dev", SessionID: "s", OwnerID: "u"}
			state := sessioncube.WorkspaceState{Lifecycle: sessioncube.LifecycleRecord{Phase: sessioncube.PhaseUnknown, PolicyRevision: "p", WorkspaceGeneration: 1}}
			_, err = s.CompareAndSwap(context.Background(), key, 1, state)
			if !errors.Is(err, tc.want) || strings.Contains(err.Error(), "private") {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestWorkspaceHTTPRejectsUnsafeConfigAndRedirects(t *testing.T) {
	for _, endpoint := range []string{"http://example.com", "https://user:secret@example.com", "https://example.com/?secret=x", "not-a-url"} {
		if _, err := NewWorkspaceStore(endpoint, "key", nil); err == nil {
			t.Fatal("unsafe configuration accepted")
		}
	}
	var leaked bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked = true }))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, 302) }))
	defer source.Close()
	s, err := NewWorkspaceStore(source.URL, "key", source.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.List(context.Background(), "dev", "", 1)
	if err == nil || leaked {
		t.Fatal("credential-bearing redirect followed")
	}
}
