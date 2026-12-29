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
