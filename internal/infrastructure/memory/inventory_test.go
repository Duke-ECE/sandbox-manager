package memory

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func TestInventoryScopesDeploymentAndSkipsInternalRecords(t *testing.T) {
	ctx := context.Background()
	store := NewWorkspaceStore()
	controller := sessioncube.NewController(store, "local", sessioncube.DefaultLifecyclePolicy())
	other := sessioncube.NewController(store, "other", sessioncube.DefaultLifecyclePolicy())
	for _, target := range []*sessioncube.Controller{controller, other} {
		if _, err := target.CurrentPolicy(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []sessioncube.WorkspaceKey{
		{DeploymentID: "local", SessionID: "session-a", OwnerID: "alice"},
		{DeploymentID: "local", SessionID: "session-b", OwnerID: "bob"},
		{DeploymentID: "other", SessionID: "session-c", OwnerID: "alice"},
	} {
		_, err := store.CompareAndSwap(ctx, key, 0, sessioncube.WorkspaceState{
			Policy: sessioncube.DefaultLifecyclePolicy(),
			Lifecycle: sessioncube.LifecycleRecord{
				Phase: sessioncube.PhaseReleased, WorkspaceGeneration: 1, PolicyRevision: "1",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for index := range 5 {
		owner := fmt.Sprintf("policy-owner-%d", index)
		current, err := controller.CurrentOwnerPolicy(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		policy := current.Policy
		policy.IdleTimeoutSeconds = 45
		if _, err := controller.UpdateOwnerPolicy(ctx, owner, fmt.Sprintf("request-%d", index), current.Revision, policy, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	first, cursor, err := controller.Inventory(ctx, "", 1)
	if err != nil || len(first) != 1 || first[0].Document.SessionID != "session-a" || cursor == "" {
		t.Fatalf("unexpected first page %v, cursor %q, error %v", first, cursor, err)
	}
	second, cursor, err := controller.Inventory(ctx, cursor, 1)
	if err != nil || len(second) != 1 || second[0].Document.SessionID != "session-b" || cursor != "" {
		t.Fatalf("unexpected second page %v, cursor %q, error %v", second, cursor, err)
	}
}
