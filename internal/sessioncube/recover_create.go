package sessioncube

import (
	"context"
	"errors"
	"time"
)

// Wait out the maximum managed lease before checking a create whose response
// never supplied a sandbox ID.
const abandonedCreateGrace = 5 * time.Minute

func abandonedCreate(state WorkspaceState, now time.Time) bool {
	record := state.Lifecycle
	pending := state.Operations[state.PendingOperation]
	return state.AllocationID != "" && state.ProviderID == "" && record.Phase == PhaseReleased &&
		record.OperationInFlight && !record.TaskLeaseUncertain && record.ActiveTasks == 0 &&
		record.ActiveTransfers == 0 && record.QueuedTasks == 0 &&
		(state.PendingOperation == "" || (pending.Action == EndWorkspace && pending.State == OperationPending)) &&
		(state.Task == nil || state.Task.Ended) &&
		!record.LastActivityAt.IsZero() && !now.Before(record.LastActivityAt.Add(abandonedCreateGrace))
}

// ReconcileAbandonedCreates never touches known instances, archives, or bindings.
func (c *Controller) ReconcileAbandonedCreates(ctx context.Context, inventory ManagedInventory, now time.Time) error {
	var observations map[string]ProviderObservation
	loaded := false
	for after := ""; ; {
		rows, err := c.store.List(ctx, c.deployment, after, 100)
		if err != nil {
			return err
		}
		for _, doc := range rows {
			if !abandonedCreate(doc.State, now) {
				continue
			}
			if !loaded {
				observations, err = inventory.ListOwnedManaged(ctx)
				if err != nil {
					return err
				}
				loaded = true
			}
			if err := c.reconcileAbandonedCreate(ctx, observations, doc, now); err != nil && !errors.Is(err, ErrConflict) {
				return err
			}
		}
		if len(rows) < 100 {
			return nil
		}
		after = rows[len(rows)-1].SessionID
	}
}

func (c *Controller) reconcileAbandonedCreate(ctx context.Context, observations map[string]ProviderObservation, doc WorkspaceDocument, now time.Time) error {
	for _, instance := range observations {
		if instance.SessionID == doc.SessionID {
			return nil
		}
	}
	defer c.lockWorkspace(doc.WorkspaceKey)()
	current, err := c.store.Load(ctx, doc.WorkspaceKey)
	if err != nil {
		return err
	}
	// Only clear the allocation that was present before checking the provider.
	if current.State.AllocationID != doc.State.AllocationID || !abandonedCreate(current.State, now) {
		return nil
	}
	current.State.AllocationID = ""
	current.State.Lifecycle.OperationInFlight = false
	_, err = c.store.CompareAndSwap(ctx, current.WorkspaceKey, current.Revision, current.State)
	return err
}
