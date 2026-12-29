package memory

import (
	"context"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

type recoveryInventory struct{ session string }

func (r recoveryInventory) ListOwnedManaged(context.Context) (map[string]sessioncube.ProviderObservation, error) {
	return map[string]sessioncube.ProviderObservation{"instance": {SessionID: r.session, State: "paused"}}, nil
}

type emptyRecoveryInventory struct{}

func (emptyRecoveryInventory) ListOwnedManaged(context.Context) (map[string]sessioncube.ProviderObservation, error) {
	return nil, nil
}

func TestAbandonedCreationRecoversOnlyAfterProviderConfirmsNoInstance(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	store := NewWorkspaceStore()
	controller := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	key, state := workspaceFixture()
	state.ProviderID = ""
	state.AllocationID = "interrupted-create"
	state.Lifecycle.Phase = sessioncube.PhaseReleased
	state.Lifecycle.OperationInFlight = true
	state.Lifecycle.LastActivityAt = now
	if err := sessioncube.ReserveFleet(ctx, store, "dev", state.AllocationID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	if err := controller.ReconcileAbandonedCreates(ctx, emptyRecoveryInventory{}, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := controller.ReconcileAbandonedCreates(ctx, recoveryInventory{session: key.SessionID}, now.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	blocked, err := store.Load(ctx, key)
	if err != nil || blocked.State.AllocationID != state.AllocationID || !blocked.State.Lifecycle.OperationInFlight {
		t.Fatalf("reservation changed prematurely: %v", err)
	}
	if err := controller.ReconcileAbandonedCreates(ctx, emptyRecoveryInventory{}, now.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	cleared, err := store.Load(ctx, key)
	if err != nil || cleared.State.AllocationID != "" || cleared.State.Lifecycle.OperationInFlight {
		t.Fatalf("abandoned allocation not cleared: %v", err)
	}
	if err := sessioncube.ReserveFleet(ctx, store, "dev", "next-create"); err != nil {
		t.Fatalf("sandbox capacity still blocked: %v", err)
	}
}

func TestAbandonedCreateCleanupKeepsAnotherWorkspacesReservation(t *testing.T) {
	ctx := context.Background()
	store := NewWorkspaceStore()
	controller := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	key, state := workspaceFixture()
	state.ProviderID = ""
	state.AllocationID = "old-create"
	state.AbandonedCreate = true
	state.Lifecycle.Phase = sessioncube.PhaseReleased
	state.Lifecycle.OperationInFlight = true
	if _, err := store.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	if err := sessioncube.ReserveFleet(ctx, store, "dev", "current-create"); err != nil {
		t.Fatal(err)
	}
	if err := controller.ReconcileAbandonedCreates(ctx, emptyRecoveryInventory{}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	cleared, err := store.Load(ctx, key)
	if err != nil || cleared.State.AllocationID != "" || cleared.State.AbandonedCreate {
		t.Fatalf("cleanup did not resume: %v", err)
	}
	if err := sessioncube.ReleaseFleet(ctx, store, "dev", "current-create"); err != nil {
		t.Fatalf("another workspace's reservation was modified: %v", err)
	}
}

func TestRecoverChecksDurableBindingAndPreservesSleep(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	store := NewWorkspaceStore()
	c := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	key, state := workspaceFixture()
	state.ProviderID = "instance"
	state.AllocationID = "reservation"
	state.Lifecycle.Phase = sessioncube.PhaseRunning
	if err := sessioncube.ReserveFleet(ctx, store, "dev", state.AllocationID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	if err := c.RecoverOwned(ctx, recoveryInventory{session: "foreign"}, now); err == nil {
		t.Fatal("unaccounted instance adopted")
	}
	if err := c.RecoverOwned(ctx, recoveryInventory{session: key.SessionID}, now); err != nil {
		t.Fatal(err)
	}
	doc, err := store.Load(ctx, key)
	if err != nil || doc.State.Lifecycle.Phase != sessioncube.PhaseSleeping || doc.State.ProviderID != "instance" || !doc.State.Lifecycle.PausedAt.Equal(now) {
		t.Fatalf("paused provider observation not reconciled: %v", err)
	}
}
