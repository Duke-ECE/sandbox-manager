package sessioncube_test

import (
	"context"
	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/memory"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"testing"
	"time"
)

type lifecycleBoundary struct{ pauses, resumes int }

func (p *lifecycleBoundary) PauseManaged(context.Context, string, string) error {
	p.pauses++
	return nil
}
func (p *lifecycleBoundary) ResumeManaged(context.Context, string, string, time.Duration) (sessioncube.Sandbox, error) {
	p.resumes++
	return nil, nil
}
func TestControllerPauseFencesActiveTasks(t *testing.T) {
	ctx := context.Background()
	store := memory.NewWorkspaceStore()
	c := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	doc, err := c.Begin(ctx, "s", "u", "turn", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	doc.State.ProviderID = "instance"
	doc.State.Lifecycle.Phase = sessioncube.PhaseRunning
	doc, err = store.CompareAndSwap(ctx, doc.WorkspaceKey, doc.Revision, doc.State)
	if err != nil {
		t.Fatal(err)
	}
	p := &lifecycleBoundary{}
	if _, err := c.Pause(ctx, "s", "u", 1, p, time.Now()); err == nil || p.pauses != 0 {
		t.Fatal("paused active task")
	}
	if _, err := c.End(ctx, "s", "u", "turn", doc.State.Task.Token, time.Now()); err != nil {
		t.Fatal(err)
	}
	paused, err := c.Pause(ctx, "s", "u", 1, p, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if paused.State.Lifecycle.Phase != sessioncube.PhaseSleeping || p.pauses != 1 || paused.State.Archive != nil {
		t.Fatal("pause must preserve without archival")
	}
	if _, err := c.Pause(ctx, "s", "u", 2, p, time.Now()); err == nil {
		t.Fatal("stale generation accepted")
	}
}

func TestControllerTickPausesOnlyIdleWorkspace(t *testing.T) {
	ctx := context.Background()
	store := memory.NewWorkspaceStore()
	c := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	now := time.Now().UTC()
	doc, err := c.Begin(ctx, "s", "u", "turn", now)
	if err != nil {
		t.Fatal(err)
	}
	doc.State.ProviderID = "instance"
	doc.State.Lifecycle.Phase = sessioncube.PhaseRunning
	if _, err = store.CompareAndSwap(ctx, doc.WorkspaceKey, doc.Revision, doc.State); err != nil {
		t.Fatal(err)
	}
	p := &lifecycleBoundary{}
	if err := c.PauseIdle(ctx, p, now.Add(59*time.Second)); err != nil {
		t.Fatal(err)
	}
	if p.pauses != 0 {
		t.Fatal("model wait counted as idle")
	}
	if _, err := c.End(ctx, "s", "u", "turn", doc.State.Task.Token, now.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := c.PauseIdle(ctx, p, now.Add(89*time.Second)); err != nil {
		t.Fatal(err)
	}
	if p.pauses != 0 {
		t.Fatal("idle threshold starts after whole turn")
	}
	if err := c.PauseIdle(ctx, p, now.Add(90*time.Second)); err != nil {
		t.Fatal(err)
	}
	if p.pauses != 1 {
		t.Fatal("idle sandbox not paused")
	}
	if err := c.PauseIdle(ctx, p, now.Add(91*time.Second)); err != nil {
		t.Fatal(err)
	}
	if p.pauses != 1 {
		t.Fatal("duplicate pause")
	}
}

func TestControllerTaskDoesNotAllocateAndStatusIsOwnerScoped(t *testing.T) {
	store := memory.NewWorkspaceStore()
	controller := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	ctx := context.Background()
	doc, err := controller.Begin(ctx, "session", "owner", "turn", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if doc.State.ProviderID != "" || doc.State.Lifecycle.ActiveTasks != 1 {
		t.Fatal("chat allocated compute or lost activity")
	}
	if _, err := controller.Status(ctx, "session", "other"); err == nil {
		t.Fatal("cross-owner read allowed")
	}
	if _, err := controller.End(ctx, "session", "owner", "turn", doc.State.Task.Token, time.Now()); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceActionIsDurableAndIdempotent(t *testing.T) {
	ctx := context.Background()
	store := memory.NewWorkspaceStore()
	c := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	now := time.Now().UTC()
	doc, err := c.Begin(ctx, "session", "owner", "turn", now)
	if err != nil {
		t.Fatal(err)
	}
	doc, err = c.End(ctx, "session", "owner", "turn", doc.State.Task.Token, now)
	if err != nil {
		t.Fatal(err)
	}
	op, err := c.RequestAction(ctx, "session", "owner", "request", doc.State.Lifecycle.WorkspaceGeneration, sessioncube.ReleaseWorkspace, now)
	if err != nil || op.State != sessioncube.OperationPending {
		t.Fatalf("request failed: %v", err)
	}
	restarted := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	again, err := restarted.RequestAction(ctx, "session", "owner", "request", op.Generation, sessioncube.ReleaseWorkspace, now)
	if err != nil || again != op {
		t.Fatal("request was not deduplicated across restart")
	}
	if _, err := restarted.Begin(ctx, "session", "owner", "another", now); err == nil {
		t.Fatal("queued release did not fence task admission")
	}
	if _, err := restarted.RequestAction(ctx, "session", "owner", "request", op.Generation, sessioncube.PauseWorkspace, now); err == nil {
		t.Fatal("request id reused with changed payload")
	}
}

func TestSchedulerQueuesReleaseAfterSleepRetention(t *testing.T) {
	ctx := context.Background()
	store := memory.NewWorkspaceStore()
	policy := sessioncube.DefaultLifecyclePolicy()
	c := sessioncube.NewController(store, "dev", policy)
	now := time.Now().UTC()
	key := sessioncube.WorkspaceKey{DeploymentID: "dev", SessionID: "s", OwnerID: "u"}
	state := sessioncube.WorkspaceState{Policy: policy, ProviderID: "instance", Lifecycle: sessioncube.LifecycleRecord{Phase: sessioncube.PhaseSleeping, WorkspaceGeneration: 1, PolicyRevision: "1", PausedAt: now}}
	if _, err := store.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	if err := c.QueueExpiredSleep(ctx, now.Add(time.Hour-time.Second)); err != nil {
		t.Fatal(err)
	}
	doc, _ := store.Load(ctx, key)
	if doc.State.PendingOperation != "" {
		t.Fatal("archive queued too early")
	}
	if err := c.QueueExpiredSleep(ctx, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	doc, _ = store.Load(ctx, key)
	if doc.State.Operations[doc.State.PendingOperation].Action != sessioncube.ReleaseWorkspace {
		t.Fatal("archive release was not queued")
	}
}

func TestEndWorkspaceClosesAdmissionBeforeCurrentTurnDrains(t *testing.T) {
	ctx := context.Background()
	store := memory.NewWorkspaceStore()
	c := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	now := time.Now().UTC()
	doc, err := c.Begin(ctx, "session", "owner", "turn", now)
	if err != nil {
		t.Fatal(err)
	}
	op, err := c.RequestAction(ctx, "session", "owner", "end", doc.State.Lifecycle.WorkspaceGeneration, sessioncube.EndWorkspace, now)
	if err != nil || op.State != sessioncube.OperationPending {
		t.Fatalf("end admission: %v", err)
	}
	closed, err := c.Status(ctx, "session", "owner")
	if err != nil || !closed.State.AdmissionClosed || closed.State.Lifecycle.ActiveTasks != 1 {
		t.Fatal("end did not retain the current task while closing admission")
	}
	if _, err := c.End(ctx, "session", "owner", "turn", doc.State.Task.Token, now); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Begin(ctx, "session", "owner", "new", now); err == nil {
		t.Fatal("ended workspace admitted work")
	}
}
