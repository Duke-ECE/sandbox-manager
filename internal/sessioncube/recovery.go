package sessioncube

import (
	"context"
	"time"
)

type ProviderObservation struct {
	SessionID string
	State     string
	EndAt     time.Time
}

type ManagedInventory interface {
	ListOwnedManaged(context.Context) (map[string]ProviderObservation, error)
}

// RecoverOwned inspects without waking. A stable durable workspace allocation
// is required before a worker may later attach or resume an instance.
func (c *Controller) RecoverOwned(ctx context.Context, inventory ManagedInventory, now time.Time) error {
	observed, err := inventory.ListOwnedManaged(ctx)
	if err != nil {
		return err
	}
	matched := make(map[string]bool)
	for after := ""; ; {
		rows, err := c.store.List(ctx, c.deployment, after, 100)
		if err != nil {
			return err
		}
		for _, doc := range rows {
			state := &doc.State
			if doc.SessionID == fleetRecordID || state.ProviderID == "" {
				continue
			}
			remote, ok := observed[state.ProviderID]
			if !ok || remote.SessionID != doc.SessionID || matched[state.ProviderID] || !validID(state.AllocationID) {
				return ErrUnready
			}
			matched[state.ProviderID] = true
			record := &state.Lifecycle
			if record.OperationInFlight || state.Operations[state.PendingOperation].State == OperationRunning {
				continue // preserve uncertain provider mutations for inspection
			}
			if record.ActiveTasks > 0 {
				record.TaskLeaseUncertain = true
			}
			switch remote.State {
			case "paused":
				if record.Phase != PhaseSleeping || record.PausedAt.IsZero() {
					record.PausedAt = now
				}
				record.Phase = PhaseSleeping
			case "running":
				record.Phase = PhaseRunning
				record.LeaseExpiresAt = remote.EndAt
			default:
				return ErrUnready
			}
			if _, err := c.store.CompareAndSwap(ctx, doc.WorkspaceKey, doc.Revision, *state); err != nil {
				return err
			}
		}
		if len(rows) < 100 {
			break
		}
		after = rows[len(rows)-1].SessionID
	}
	if len(matched) != len(observed) {
		return ErrUnready
	}
	return nil
}
