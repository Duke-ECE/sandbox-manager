package memory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func TestSharedTaskUsesOriginatingSession(t *testing.T) {
	ctx := context.Background()
	store := NewWorkspaceStore()
	key, state := workspaceFixture()
	state.Lifecycle.Phase = sessioncube.PhaseRunning
	if _, err := store.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	tasks := sessioncube.NewTaskService(store)
	now := time.Now().UTC()
	if _, err := tasks.BeginForSession(ctx, key, "session-a", "task", "token", now, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.BeginForSession(ctx, key, "session-b", "task", "other", now, time.Minute); !errors.Is(err, sessioncube.ErrConflict) {
		t.Fatalf("sibling reused current task: %v", err)
	}
	if _, err := tasks.EndForSession(ctx, key, "session-b", "task", "token", now); err == nil {
		t.Fatal("sibling ended current task")
	}
	if _, err := tasks.EndForSession(ctx, key, "session-a", "task", "token", now); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.BeginForSession(ctx, key, "session-b", "next", "other", now, time.Minute); err != nil {
		t.Fatal(err)
	}
}

func TestSharedEndKeepsSiblingTaskAndInstance(t *testing.T) {
	ctx := context.Background()
	store := NewWorkspaceStore()
	key, state := workspaceFixture()
	state.Shared = true
	state.Lifecycle.Phase = sessioncube.PhaseRunning
	if _, err := store.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	c := sessioncube.NewController(store, key.DeploymentID, sessioncube.DefaultLifecyclePolicy())
	c.SetDirectory(singleSharedBinding{key.SessionID})
	now := time.Now().UTC()
	task, err := c.Begin(ctx, "session-b", key.OwnerID, "task-b", now)
	if err != nil {
		t.Fatal(err)
	}
	op, err := c.RequestSessionAction(ctx, "session-a", key.OwnerID, "end-session", 1, sessioncube.EndWorkspace, now)
	if err != nil || op.State != sessioncube.OperationSucceeded {
		t.Fatalf("end failed: %v", err)
	}
	a, _ := c.Status(ctx, "session-a", key.OwnerID)
	b, _ := c.Status(ctx, "session-b", key.OwnerID)
	if !a.State.AdmissionClosed || b.State.AdmissionClosed || b.State.ProviderID != state.ProviderID || b.State.PendingOperation != "" {
		t.Fatal("session end affected the shared workspace")
	}
	if _, err := c.Renew(ctx, "session-b", key.OwnerID, "task-b", task.State.Task.Token, now); err != nil {
		t.Fatal(err)
	}
}

type singleSharedBinding struct {
	storageKey string
}

func (one singleSharedBinding) Resolve(context.Context, sessioncube.WorkspaceKey) (sessioncube.WorkspaceBinding, error) {
	return sessioncube.WorkspaceBinding{WorkspaceID: "f8102621-c7ee-4bc6-9b47-2476ef0b4aac", StorageKey: one.storageKey}, nil
}

func (one singleSharedBinding) Bind(context.Context, sessioncube.WorkspaceKey, string, sessioncube.WorkspaceState) (sessioncube.WorkspaceBinding, error) {
	return sessioncube.WorkspaceBinding{}, sessioncube.ErrInvalid
}

func (one singleSharedBinding) ListOwned(context.Context, string, string, string, int) ([]sessioncube.WorkspaceBinding, error) {
	return nil, sessioncube.ErrInvalid
}
