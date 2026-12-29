package memory

import (
	"context"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

type executionProvider struct {
	sessioncube.ManagedProvider
	creates      int
	destroys     int
	checkDestroy func() error
}

func (p *executionProvider) DestroyManaged(context.Context, string, string) error {
	p.destroys++
	return p.checkDestroy()
}

func TestReleaseWaitsForCommittedArchive(t *testing.T) {
	for _, fail := range []bool{true, false} {
		ctx := context.Background()
		now := time.Now().UTC()
		store := NewWorkspaceStore()
		c := sessioncube.NewController(store, "local", sessioncube.DefaultLifecyclePolicy())
		provider := &executionProvider{}
		task, err := c.Begin(ctx, "session", "owner", "turn", now)
		if err != nil {
			t.Fatal(err)
		}
		token := task.State.Task.Token
		if err := c.Execute(ctx, "session", "owner", "turn", token, provider, nil, "base", now, func(sessioncube.Sandbox) error { return nil }); err != nil {
			t.Fatal(err)
		}
		doc, err := c.End(ctx, "session", "owner", "turn", token, now)
		if err != nil {
			t.Fatal(err)
		}
		provider.checkDestroy = func() error {
			saved, err := c.Status(ctx, "session", "owner")
			if err != nil || saved.State.Archive == nil {
				t.Fatal("destroy preceded durable archive commit")
			}
			return nil
		}
		boundary := &archiveBoundary{fail: fail}
		op, err := c.RequestAction(ctx, "session", "owner", "release", doc.State.Lifecycle.WorkspaceGeneration, sessioncube.ReleaseWorkspace, now)
		if err != nil {
			t.Fatal(err)
		}
		err = c.RunPendingActions(ctx, provider, boundary, boundary, "workspaces/dev/", now)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.Status(ctx, "session", "owner")
		if err != nil {
			t.Fatal(err)
		}
		op = got.State.Operations[op.ID]
		if fail {
			if op.State != sessioncube.OperationFailed || provider.destroys != 0 || got.State.AllocationID == "" {
				t.Fatal("release destroyed after failed upload")
			}
		} else if op.State != sessioncube.OperationSucceeded || provider.destroys != 1 || got.State.ProviderID != "" || got.State.Archive == nil || got.State.AllocationID != "" {
			t.Fatalf("release did not preserve archive and free compute: %v", err)
		}
	}
}

func TestIndependentWorkspacesCanExecuteConcurrently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	now := time.Now().UTC()
	c := sessioncube.NewController(NewWorkspaceStore(), "dev", sessioncube.DefaultLifecyclePolicy())
	entered := make(chan string, 2)
	finished := make(chan error, 2)
	for _, id := range []string{"workspace-a", "workspace-b"} {
		task, err := c.Begin(ctx, id, "owner", "turn", now)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			finished <- c.Execute(ctx, id, "owner", "turn", task.State.Task.Token, &executionProvider{}, nil, "base", now, func(sessioncube.Sandbox) error {
				entered <- id
				<-ctx.Done()
				return nil
			})
		}()
	}
	for range 2 {
		select {
		case <-entered:
		case err := <-finished:
			t.Fatalf("workspace stopped before parallel execution: %v", err)
		case <-ctx.Done():
			t.Fatal("independent workspace execution serialized")
		}
	}
	cancel()
	for range 2 {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
}

type executionSandbox struct{ sessioncube.Sandbox }

func (executionSandbox) ID() string { return "instance" }

func (p *executionProvider) CreateManaged(context.Context, string, string, time.Duration) (sessioncube.Sandbox, error) {
	p.creates++
	return executionSandbox{}, nil
}

func TestExecuteAllocatesOnlyForAuthorizedTask(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	store := NewWorkspaceStore()
	c := sessioncube.NewController(store, "local", sessioncube.DefaultLifecyclePolicy())
	provider := &executionProvider{}
	task, err := c.Begin(ctx, "session", "owner", "turn", now)
	if err != nil {
		t.Fatal(err)
	}
	executed := false
	run := func(sb sessioncube.Sandbox) error {
		executed = sb.ID() == "instance"
		return nil
	}
	if err := c.Execute(ctx, "session", "owner", "turn", "wrong", provider, nil, "base", now, run); err == nil || executed || provider.creates != 0 {
		t.Fatal("unauthorized execution started")
	}
	if err := c.Execute(ctx, "session", "owner", "turn", task.State.Task.Token, provider, nil, "base", now, run); err != nil {
		t.Fatal(err)
	}
	doc, err := c.Status(ctx, "session", "owner")
	if err != nil || !executed || provider.creates != 1 || doc.State.ProviderID != "instance" || doc.State.Lifecycle.OperationInFlight {
		t.Fatalf("execution was not recorded: %v", err)
	}
}
