package sessioncube

import (
	"context"
	"errors"
	"time"
)

// Wait out the maximum managed lease before checking running and paused
// inventory for a create whose response never supplied a sandbox ID.
const abandonedCreateGrace = 5 * time.Minute

// ReconcileAbandonedCreates never touches known instances, archives, or bindings.
func (c *Controller) ReconcileAbandonedCreates(ctx context.Context, inventory ManagedInventory, now time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for after := ""; ; {
		rows, err := c.store.List(ctx, c.deployment, after, 100)
		if err != nil {
			return err
		}
		for _, doc := range rows {
			state, record := doc.State, doc.State.Lifecycle
			pending := state.Operations[state.PendingOperation]
			if state.AllocationID == "" || state.ProviderID != "" || record.Phase != PhaseReleased ||
				!record.OperationInFlight || record.TaskLeaseUncertain || record.ActiveTasks != 0 ||
				record.ActiveTransfers != 0 || record.QueuedTasks != 0 ||
				(state.PendingOperation != "" && (pending.Action != EndWorkspace || pending.State != OperationPending)) ||
				(state.Task != nil && !state.Task.Ended) {
				continue
			}
			if !state.AbandonedCreate && (record.LastActivityAt.IsZero() || now.Before(record.LastActivityAt.Add(abandonedCreateGrace))) {
				continue
			}
			if err := c.reconcileAbandonedCreate(ctx, inventory, doc); err != nil {
				return err
			}
		}
		if len(rows) < 100 {
			return nil
		}
		after = rows[len(rows)-1].SessionID
	}
}

func (c *Controller) reconcileAbandonedCreate(ctx context.Context, inventory ManagedInventory, doc WorkspaceDocument) error {
	key := WorkspaceKey{DeploymentID: c.deployment, SessionID: fleetRecordID, OwnerID: fleetRecordID}
	quota, err := c.store.Load(ctx, key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	holdsSlot := quota.State.ProviderID == doc.State.AllocationID
	if !doc.State.AbandonedCreate {
		if !holdsSlot {
			return nil
		}
		observed, err := inventory.ListOwnedManaged(ctx)
		if err != nil || len(observed) != 0 {
			return err
		}
		// Persist the decision first so cleanup can finish after a restart.
		doc.State.AbandonedCreate = true
		doc, err = c.store.CompareAndSwap(ctx, doc.WorkspaceKey, doc.Revision, doc.State)
		if err != nil {
			return err
		}
	}
	if holdsSlot {
		if err := ReleaseFleet(ctx, c.store, c.deployment, doc.State.AllocationID); err != nil {
			return err
		}
	}
	doc.State.AllocationID = ""
	doc.State.AbandonedCreate = false
	doc.State.Lifecycle.OperationInFlight = false
	_, err = c.store.CompareAndSwap(ctx, doc.WorkspaceKey, doc.Revision, doc.State)
	return err
}
