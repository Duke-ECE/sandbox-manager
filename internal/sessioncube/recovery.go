package sessioncube

import (
	"context"
	"errors"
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

// RecoverOwned inspects without waking. A stable durable binding and matching
// allocation are required before a worker may later attach or resume it.
func (c *Controller) RecoverOwned(ctx context.Context, inventory ManagedInventory, now time.Time) error {
	observed, err := inventory.ListOwnedManaged(ctx)
	if err != nil {
		return err
	}
	quota, err := c.store.Load(ctx, WorkspaceKey{DeploymentID: c.deployment, SessionID: fleetRecordID, OwnerID: fleetRecordID})
	if err != nil && !errors.Is(err, ErrNotFound) {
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
			if !ok || remote.SessionID != doc.SessionID || matched[state.ProviderID] || state.AllocationID == "" || state.AllocationID != quota.State.ProviderID {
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
