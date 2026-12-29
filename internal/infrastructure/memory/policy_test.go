package memory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func TestDeploymentPolicyCASAndOwnerDefaults(t *testing.T) {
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
	limit := int64(3)
	policy.MaxAllocatedInstances = limit
	saved, err := c.UpdatePolicy(ctx, "deploy", "request", current.Revision, policy, now)
	if err != nil || saved.Revision != 2 {
		t.Fatalf("save failed: %v", err)
	}
	restarted := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	if _, err := restarted.UpdatePolicy(ctx, "deploy", "another", 1, policy, now); !errors.Is(err, sessioncube.ErrConflict) {
		t.Fatalf("stale save: %v", err)
	}
	owner, err := restarted.CurrentOwnerPolicy(ctx, "owner")
	if err != nil || owner.Revision != 1 || owner.Policy.IdleTimeoutSeconds != 45 || owner.Policy.MaxAllocatedInstances != limit {
		t.Fatalf("owner did not inherit deployment defaults: %+v, %v", owner, err)
	}
	doc, err := restarted.Begin(ctx, "s", "owner", "turn", now)
	if err != nil || doc.State.Policy.IdleTimeoutSeconds != 45 || doc.State.Lifecycle.PolicyRevision != "1" {
		t.Fatalf("new instance did not pin owner policy: %v", err)
	}
	policy.IdleTimeoutSeconds = 0
	if _, err := restarted.UpdatePolicy(ctx, "deploy", "invalid", 2, policy, now); !errors.Is(err, sessioncube.ErrInvalid) {
		t.Fatalf("invalid policy: %v", err)
	}
}

func TestOwnerPolicyIsolationAndLockedDeploymentFields(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	controller := sessioncube.NewController(NewWorkspaceStore(), "dev", sessioncube.DefaultLifecyclePolicy())
	alice, err := controller.CurrentOwnerPolicy(ctx, "alice")
	if err != nil || alice.Revision != 1 {
		t.Fatalf("initial owner policy: %+v, %v", alice, err)
	}
	policy := alice.Policy
	policy.IdleTimeoutSeconds = 45
	policy.SleepRetentionSeconds = 7200
	policy.ProviderLeaseSeconds = 123
	policy.MaxAllocatedInstances = 9
	saved, err := controller.UpdateOwnerPolicy(ctx, "alice", "pref", alice.Revision, policy, now)
	if err != nil || saved.Revision != 2 || saved.Policy.IdleTimeoutSeconds != 45 || saved.Policy.SleepRetentionSeconds != 7200 {
		t.Fatalf("owner save failed: %+v, %v", saved, err)
	}
	deployment, err := controller.CurrentPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Policy.ProviderLeaseSeconds != deployment.Policy.ProviderLeaseSeconds || saved.Policy.MaxAllocatedInstances != deployment.Policy.MaxAllocatedInstances {
		t.Fatalf("owner changed deployment-owned fields: %+v", saved.Policy)
	}
	bob, err := controller.CurrentOwnerPolicy(ctx, "bob")
	if err != nil || bob.Revision != 1 || bob.Policy.IdleTimeoutSeconds != 60 {
		t.Fatalf("owner policy leaked: %+v, %v", bob, err)
	}
	if _, err := controller.UpdateOwnerPolicy(ctx, "alice", "stale", 1, policy, now); !errors.Is(err, sessioncube.ErrConflict) {
		t.Fatalf("stale owner save: %v", err)
	}
	invalid := saved.Policy
	invalid.IdleTimeoutSeconds = 0
	if _, err := controller.UpdateOwnerPolicy(ctx, "alice", "invalid", saved.Revision, invalid, now); !errors.Is(err, sessioncube.ErrInvalid) {
		t.Fatalf("invalid owner policy: %v", err)
	}
	doc, err := controller.Begin(ctx, "s", "alice", "turn", now)
	if err != nil || doc.State.Policy.IdleTimeoutSeconds != 45 || doc.State.Lifecycle.PolicyRevision != "2" {
		t.Fatalf("workspace did not pin owner policy: %v", err)
	}
}
