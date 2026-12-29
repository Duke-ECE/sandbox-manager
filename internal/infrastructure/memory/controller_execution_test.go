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
			if op.State != sessioncube.OperationFailed || provider.destroys != 0 {
				t.Fatal("release destroyed after failed upload")
			}
		} else if op.State != sessioncube.OperationSucceeded || provider.destroys != 1 || got.State.ProviderID != "" || got.State.Archive == nil {
			t.Fatalf("release did not preserve archive and free compute: %v", err)
		} else if err := sessioncube.ReserveFleet(ctx, store, "local", "next"); err != nil {
			t.Fatalf("release did not free quota: %v", err)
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
