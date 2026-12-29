package sessioncube

import (
	"context"
	"strings"
	"time"
)

// Release preserves the last committed archive if export, upload, or provider
// deletion fails. Failed or uncertain actions keep the fleet reservation.
func (c *Controller) Release(ctx context.Context, session, owner string, generation uint64, provider ManagedProvider, exporter WorkspaceExporter, writer ArchiveWriter, prefix string, now time.Time) (WorkspaceDocument, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if provider == nil || exporter == nil || writer == nil || !strings.HasSuffix(prefix, "/") || now.IsZero() {
		return WorkspaceDocument{}, ErrInvalid
	}
	key := c.key(session, owner)
	doc, err := c.store.Load(ctx, key)
	if err != nil {
		return doc, err
	}
	record := &doc.State.Lifecycle
	if record.WorkspaceGeneration != generation {
		return WorkspaceDocument{}, ErrConflict
	}
	if record.OperationInFlight || record.ActiveTasks != 0 || record.QueuedTasks != 0 || record.ActiveTransfers != 0 || record.TaskLeaseUncertain {
		return WorkspaceDocument{}, ErrUnready
	}
	if record.Phase == PhaseReleased && doc.State.ProviderID == "" {
		return doc, nil
	}
	if (record.Phase != PhaseRunning && record.Phase != PhaseSleeping) || doc.State.ProviderID == "" || !validID(doc.State.AllocationID) {
		return WorkspaceDocument{}, ErrUnready
	}
	sleeping := record.Phase == PhaseSleeping
	lease := doc.State.Policy.ProviderLeaseSeconds
	timeout := doc.State.Policy.ArchiveTimeoutSeconds
	if lease <= 0 || lease > 300 || timeout <= 0 || timeout >= lease {
		return WorkspaceDocument{}, ErrInvalid
	}
	record.Phase = PhaseArchiving
	record.OperationInFlight = true
	doc, err = c.store.CompareAndSwap(ctx, key, doc.Revision, doc.State)
	if err != nil {
		return doc, err
	}
	archiveCtx, cancel := context.WithTimeout(ctx, time.Duration(timeout)*time.Second)
	defer cancel()
	if sleeping {
		instance, err := provider.ResumeManaged(archiveCtx, doc.State.ProviderID, session, time.Duration(lease)*time.Second)
		if err != nil {
			return WorkspaceDocument{}, err
		}
		if instance == nil || instance.ID() != doc.State.ProviderID {
			return WorkspaceDocument{}, ErrUnready
		}
	}
	object := prefix + c.deployment + "/" + session + "/" + capability() + ".zip"
	doc, err = SaveWorkspace(archiveCtx, c.store, exporter, writer, key, doc.Revision, "default", object, now, localArchiveLimits)
	if err != nil {
		return doc, err
	}
	if err := provider.DestroyManaged(archiveCtx, doc.State.ProviderID, session); err != nil {
		return WorkspaceDocument{}, err
	}
	allocation := doc.State.AllocationID
	doc.State.ProviderID = ""
	doc.State.AllocationID = ""
	doc.State.Lifecycle.Phase = PhaseReleased
	doc.State.Lifecycle.OperationInFlight = false
	doc, err = c.store.CompareAndSwap(archiveCtx, key, doc.Revision, doc.State)
	if err != nil {
		return doc, err
	}
	if err := ReleaseFleet(archiveCtx, c.store, c.deployment, allocation); err != nil {
		return WorkspaceDocument{}, err
	}
	return doc, nil
}
