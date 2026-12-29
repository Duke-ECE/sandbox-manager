package grpc

import (
	"context"
	"testing"
	"time"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/memory"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type ownedTestDirectory struct {
	bindings map[string][]sessioncube.WorkspaceBinding
	sessions map[string][]sessioncube.InventorySession
}

func (d ownedTestDirectory) Resolve(context.Context, sessioncube.WorkspaceKey) (sessioncube.WorkspaceBinding, error) {
	return sessioncube.WorkspaceBinding{}, sessioncube.ErrNotFound
}

func (d ownedTestDirectory) Bind(context.Context, sessioncube.WorkspaceKey, string, sessioncube.WorkspaceState) (sessioncube.WorkspaceBinding, error) {
	return sessioncube.WorkspaceBinding{}, sessioncube.ErrInvalid
}

func (d ownedTestDirectory) ListOwned(_ context.Context, _, owner, _ string, limit int) ([]sessioncube.WorkspaceBinding, error) {
	rows := d.bindings[owner]
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

func (d ownedTestDirectory) InventoryBindings(_ context.Context, _ string, keys []string) ([]sessioncube.InventoryBinding, error) {
	rows := make([]sessioncube.InventoryBinding, 0, len(keys))
	for _, key := range keys {
		rows = append(rows, sessioncube.InventoryBinding{
			WorkspaceBinding: sessioncube.WorkspaceBinding{StorageKey: key},
			Sessions:         d.sessions[key],
		})
	}
	return rows, nil
}

func TestOwnedSandboxUsageScopesToOwnerAndIncludesSessions(t *testing.T) {
	ctx := context.Background()
	store := memory.NewWorkspaceStore()
	policy := sessioncube.DefaultLifecyclePolicy()
	controller := sessioncube.NewController(store, "local", policy)
	now := time.Now().UTC()
	workspaceID := "f8102621-c7ee-4bc6-9b47-2476ef0b4aac"
	key := sessioncube.WorkspaceKey{DeploymentID: "local", SessionID: "session-a", OwnerID: "alice"}
	if _, err := store.CompareAndSwap(ctx, key, 0, sessioncube.WorkspaceState{
		ProviderID: "test-instance", Policy: policy,
		Lifecycle: sessioncube.LifecycleRecord{
			Phase: sessioncube.PhaseRunning, PolicyRevision: "2", WorkspaceGeneration: 1,
			LastActivityAt: now,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CompareAndSwap(ctx, sessioncube.WorkspaceKey{DeploymentID: "local", SessionID: "session-b", OwnerID: "bob"}, 0, sessioncube.WorkspaceState{
		Policy: policy,
		Lifecycle: sessioncube.LifecycleRecord{
			Phase: sessioncube.PhaseRunning, PolicyRevision: "1", WorkspaceGeneration: 1,
			LastActivityAt: now,
		},
	}); err != nil {
		t.Fatal(err)
	}
	controller.SetDirectory(ownedTestDirectory{
		bindings: map[string][]sessioncube.WorkspaceBinding{
			"alice": {{WorkspaceID: workspaceID, StorageKey: "session-a"}},
			"bob":   {{WorkspaceID: "a8102621-c7ee-4bc6-9b47-2476ef0b4aac", StorageKey: "session-b"}},
		},
		sessions: map[string][]sessioncube.InventorySession{
			"session-a": {{SessionID: "session-a"}},
		},
	})
	handler := NewLifecycleHandler(controller)
	handler.SetPolicyToken("inventory-test")
	req := &v3.ListOwnedSandboxesRequest{OwnerId: "alice"}
	if _, err := handler.ListOwnedSandboxes(ctx, req); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unprivileged usage returned %v", err)
	}
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-workspace-policy-token", "inventory-test"))
	result, err := handler.ListOwnedSandboxes(ctx, req)
	if err != nil || len(result.GetEntries()) != 1 {
		t.Fatalf("owner usage %v, error %v", result, err)
	}
	entry := result.GetEntries()[0]
	if entry.GetWorkspace().GetWorkspaceId() != workspaceID ||
		entry.GetWorkspace().GetPhase() != v3.WorkspacePhase_WORKSPACE_PHASE_READY ||
		entry.GetWorkspace().GetPolicyRevision() != 2 ||
		len(entry.GetSessions()) != 1 || entry.GetSessions()[0].GetSessionId() != "session-a" {
		t.Fatalf("wrong owner projection: %v", entry)
	}
	other, err := handler.ListOwnedSandboxes(ctx, &v3.ListOwnedSandboxesRequest{OwnerId: "bob"})
	if err != nil || len(other.GetEntries()) != 1 || other.GetEntries()[0].GetWorkspace().GetWorkspaceId() != "a8102621-c7ee-4bc6-9b47-2476ef0b4aac" {
		t.Fatalf("owner isolation failed: %v, %v", other, err)
	}
	if _, err := handler.ListOwnedSandboxes(ctx, &v3.ListOwnedSandboxesRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing owner returned %v", err)
	}
}
