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

func TestInventoryRequiresPrivilegeAndReportsSleepingInstance(t *testing.T) {
	ctx := context.Background()
	store := memory.NewWorkspaceStore()
	policy := sessioncube.DefaultLifecyclePolicy()
	handler := NewLifecycleHandler(sessioncube.NewController(store, "local", policy))
	handler.SetPolicyToken("inventory-test")
	now := time.Now().UTC()
	key := sessioncube.WorkspaceKey{DeploymentID: "local", SessionID: "session-a", OwnerID: "alice"}
	_, err := store.CompareAndSwap(ctx, key, 0, sessioncube.WorkspaceState{
		ProviderID: "test-instance", Policy: policy,
		Lifecycle: sessioncube.LifecycleRecord{
			Phase: sessioncube.PhaseSleeping, PolicyRevision: "2", WorkspaceGeneration: 1,
			PausedAt: now, RetentionExpiresAt: now.Add(time.Hour),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := &v3.ListWorkspacesRequest{ActorId: "admin"}
	if _, err := handler.ListWorkspaces(ctx, req); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unprivileged list returned %v", err)
	}
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-workspace-policy-token", "inventory-test"))
	result, err := handler.ListWorkspaces(ctx, req)
	if err != nil || len(result.GetEntries()) != 1 {
		t.Fatalf("inventory result %v, error %v", result, err)
	}
	entry := result.GetEntries()[0]
	if entry.GetInstanceId() != "test-instance" || entry.GetWorkspace().GetPhase() != v3.WorkspacePhase_WORKSPACE_PHASE_SLEEPING ||
		entry.GetWorkspace().GetPolicyRevision() != 2 || !entry.GetPausedAt().AsTime().Equal(now) ||
		len(entry.GetSessions()) != 1 || entry.GetSessions()[0].GetSessionId() != "session-a" {
		t.Fatalf("wrong inventory projection: %v", entry)
	}
}
