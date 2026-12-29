package memory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func TestWorkspaceCapacityUnlimitedByDefaultAndAtomicWhenLimited(t *testing.T) {
	ctx := context.Background()
	store := NewWorkspaceStore()
	controller := sessioncube.NewController(store, "dev", sessioncube.DefaultLifecyclePolicy())
	allocate := func(index int) error {
		key, state := workspaceFixture()
		key.SessionID = fmt.Sprintf("workspace-%d", index)
		state.ProviderID = ""
		state.Lifecycle.Phase = sessioncube.PhaseReleased
		row, err := store.CompareAndSwap(ctx, key, 0, state)
		if err != nil {
			return err
		}
		state.AllocationID = fmt.Sprintf("allocation-%d", index)
		state.Lifecycle.OperationInFlight = true
		_, err = store.ReserveWorkspace(ctx, key, row.Revision, state)
		return err
	}
	for index := range 2 {
		if err := allocate(index); err != nil {
			t.Fatalf("unlimited allocation rejected: %v", err)
		}
	}
	policy := sessioncube.DefaultLifecyclePolicy()
	policy.MaxAllocatedInstances = 3
	if _, err := controller.UpdatePolicy(ctx, "admin", "limit", 1, policy, time.Now()); err != nil {
		t.Fatal(err)
	}
	var admitted atomic.Int32
	var group sync.WaitGroup
	for index := 2; index < 10; index++ {
		group.Go(func() {
			switch err := allocate(index); {
			case err == nil:
				admitted.Add(1)
			case !errors.Is(err, sessioncube.ErrCapacity):
				t.Errorf("unexpected admission failure: %v", err)
			}
		})
	}
	group.Wait()
	if got := admitted.Load(); got != 1 {
		t.Fatalf("capacity allowed %d more allocations, want 1", got)
	}
}
