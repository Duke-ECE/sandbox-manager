package memory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func TestPolicyCASAndNewWorkspacePinning(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	store := NewWorkspaceStore()
	c := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	current, err := c.CurrentPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	policy := current.Policy
	policy.IdleTimeoutSeconds = 45
	saved, err := c.UpdatePolicy(ctx, "admin", "request", current.Revision, policy, now)
	if err != nil || saved.Revision != 2 {
		t.Fatalf("save failed: %v", err)
	}
	restarted := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	if _, err := restarted.UpdatePolicy(ctx, "admin", "another", 1, policy, now); !errors.Is(err, sessioncube.ErrConflict) {
		t.Fatalf("stale save: %v", err)
	}
	doc, err := restarted.Begin(ctx, "s", "owner", "turn", now)
	if err != nil || doc.State.Policy.IdleTimeoutSeconds != 45 || doc.State.Lifecycle.PolicyRevision != "2" {
		t.Fatalf("new instance did not pin stored policy: %v", err)
	}
	policy.IdleTimeoutSeconds = 0
	if _, err := restarted.UpdatePolicy(ctx, "admin", "invalid", 2, policy, now); !errors.Is(err, sessioncube.ErrInvalid) {
		t.Fatalf("invalid policy: %v", err)
	}
}
