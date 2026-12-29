package memory

import (
	"context"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"sync"
	"sync/atomic"
	"testing"
)

func TestFleetReservationHasSingleWinner(t *testing.T) {
	store := NewWorkspaceStore()
	ctx := context.Background()
	var wins atomic.Int32
	var wg sync.WaitGroup
	for _, id := range []string{"one", "two", "three", "four"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if sessioncube.ReserveFleet(ctx, store, "dev", id) == nil {
				wins.Add(1)
			}
		}(id)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("allocated %d concurrent reservations", wins.Load())
	}
}

func TestFleetReleaseRequiresReservationHolder(t *testing.T) {
	store := NewWorkspaceStore()
	ctx := context.Background()
	if err := sessioncube.ReserveFleet(ctx, store, "dev", "one"); err != nil {
		t.Fatal(err)
	}
	if err := sessioncube.ReleaseFleet(ctx, store, "dev", "other"); err == nil {
		t.Fatal("released a foreign reservation")
	}
	if err := sessioncube.ReleaseFleet(ctx, store, "dev", "one"); err != nil {
		t.Fatal(err)
	}
	if err := sessioncube.ReserveFleet(ctx, store, "dev", "two"); err != nil {
		t.Fatal(err)
	}
}
