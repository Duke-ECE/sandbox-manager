package memory

import (
	"context"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"testing"
	"time"
)

func TestDurableTaskAdmissionAndDetachedReads(t *testing.T) {
	ctx := context.Background()
	store := NewWorkspaceStore()
	key, state := workspaceFixture()
	state.Lifecycle.Phase = sessioncube.PhaseRunning
	now := time.Now().UTC()
	_, err := store.CompareAndSwap(ctx, key, 0, state)
	if err != nil {
		t.Fatal(err)
	}
	svc := sessioncube.NewTaskService(store)
	doc, err := svc.Begin(ctx, key, "turn-1", "capability-1", now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if doc.State.Lifecycle.ActiveTasks != 1 {
		t.Fatal("model wait not counted as active")
	}
	// Retry returns the existing token, never overwrites its lease.
	retry, err := svc.Begin(ctx, key, "turn-1", "different-token", now, time.Minute)
	if err != nil || retry.State.Task.Token != "capability-1" {
		t.Fatal("begin is not idempotent")
	}
	doc.State.Task.Token = "mutated"
	loaded, _ := store.Load(ctx, key)
	if loaded.State.Task.Token != "capability-1" {
		t.Fatal("read mutated persisted task")
	}
	if _, err := svc.Begin(ctx, key, "turn-2", "token-2", now, time.Minute); err == nil {
		t.Fatal("overlapping task admitted")
	}
	if _, err := svc.Renew(ctx, key, "turn-1", "capability-1", now.Add(time.Minute), time.Minute); err == nil {
		t.Fatal("expired lease revived")
	}
	if _, err := svc.End(ctx, key, "turn-1", "capability-1", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	loaded, _ = store.Load(ctx, key)
	if loaded.State.Lifecycle.ActiveTasks != 0 || !loaded.State.Task.Ended {
		t.Fatal("end not durable")
	}
	if _, err := svc.Begin(ctx, key, "turn-1", "new-token", now, time.Minute); err == nil {
		t.Fatal("completed task reused")
	}
	loaded.State.AdmissionClosed = true
	if _, err := store.CompareAndSwap(ctx, key, loaded.Revision, loaded.State); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Begin(ctx, key, "turn-2", "token-2", now, time.Minute); err == nil {
		t.Fatal("ended session admitted work")
	}
}
