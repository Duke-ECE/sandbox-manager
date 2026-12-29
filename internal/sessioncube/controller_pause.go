package sessioncube

import (
	"context"
	"time"
)

type PauseProvider interface {
	PauseManaged(context.Context, string, string) error
}

// Pause reserves the state before cloud mutation. Uncertain outcomes retain
// their durable reservation; another worker may inspect but must not take over
// or admit tools until it has reconciled the provider action.
func (c *Controller) Pause(ctx context.Context, session, owner string, generation uint64, provider PauseProvider, now time.Time) (WorkspaceDocument, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if provider == nil || now.IsZero() {
		return WorkspaceDocument{}, ErrInvalid
	}
	key := c.key(session, owner)
	doc, err := c.store.Load(ctx, key)
	if err != nil {
		return doc, err
	}
	r := &doc.State.Lifecycle
	if r.WorkspaceGeneration != generation {
		return WorkspaceDocument{}, ErrConflict
	}
	if r.OperationInFlight || r.ActiveTasks != 0 || r.QueuedTasks != 0 || r.ActiveTransfers != 0 || r.TaskLeaseUncertain {
		return WorkspaceDocument{}, ErrUnready
	}
	if r.Phase == PhaseSleeping {
		return doc, nil
	}
	if r.Phase != PhaseRunning || doc.State.ProviderID == "" {
		return WorkspaceDocument{}, ErrUnready
	}
	r.OperationInFlight = true
	doc, err = c.store.CompareAndSwap(ctx, key, doc.Revision, doc.State)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	if err := provider.PauseManaged(ctx, doc.State.ProviderID, session); err != nil {
		return WorkspaceDocument{}, err
	}
	doc.State.Lifecycle.Phase = PhaseSleeping
	doc.State.Lifecycle.PausedAt = now
	doc.State.Lifecycle.OperationInFlight = false
	return c.store.CompareAndSwap(ctx, key, doc.Revision, doc.State)
}
