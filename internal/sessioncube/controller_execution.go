package sessioncube

import (
	"context"
	"fmt"
	"time"
)

type ManagedProvider interface {
	PauseProvider
	CreateManaged(context.Context, string, string, time.Duration) (Sandbox, error)
	Connect(context.Context, string) (Sandbox, error)
	ResumeManaged(context.Context, string, string, time.Duration) (Sandbox, error)
	DestroyManaged(context.Context, string, string) error
}

type ArchiveReader interface {
	Load(context.Context, string, string, ArchiveLimits) ([]WorkspaceFile, error)
}

var localArchiveLimits = ArchiveLimits{MaxBytes: 100 << 20, MaxFileBytes: 1 << 20, MaxFiles: 10000}

// Execute reserves the workspace before touching compute. Persisting provider
// identity before restoration ensures a failed restore cannot start a second
// billable instance or expose a partial workspace to the next tool.
func (c *Controller) Execute(ctx context.Context, session, owner, task, token string, provider ManagedProvider, archives ArchiveReader, template string, now time.Time, run func(Sandbox) error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if provider == nil || run == nil || template == "" {
		return ErrInvalid
	}
	key, _, err := c.sessionKey(ctx, session, owner)
	if err != nil {
		return err
	}
	doc, err := c.store.Load(ctx, key)
	if err != nil {
		return err
	}
	state := &doc.State
	record := &state.Lifecycle
	if state.AdmissionClosed || state.ClosedSessions[session] || state.Task == nil || !state.Task.belongsTo(session, key.SessionID) || record.OperationInFlight || record.TaskLeaseUncertain {
		return ErrUnready
	}
	if err := state.Task.Authorize(task, token, now); err != nil {
		return err
	}
	switch record.Phase {
	case PhaseReleased, PhaseSleeping, PhaseRunning:
	default:
		return ErrUnready
	}
	lease := state.Policy.ProviderLeaseSeconds
	if lease <= 0 || lease > 300 {
		return ErrInvalid
	}
	ttl := time.Duration(lease) * time.Second
	create := record.Phase == PhaseReleased
	if create {
		if state.ProviderID != "" || state.AllocationID != "" || (state.Archive != nil && archives == nil) {
			return ErrUnready
		}
		state.AllocationID = capability()
		if err := ReserveFleet(ctx, c.store, c.deployment, state.AllocationID); err != nil {
			return err
		}
		record.WorkspaceGeneration++
	}
	record.OperationInFlight = true
	doc, err = c.store.CompareAndSwap(ctx, key, doc.Revision, *state)
	if err != nil {
		return err
	}
	var sandbox Sandbox
	switch doc.State.Lifecycle.Phase {
	case PhaseReleased:
		sandbox, err = provider.CreateManaged(ctx, key.SessionID, template, ttl)
	case PhaseSleeping:
		sandbox, err = provider.ResumeManaged(ctx, doc.State.ProviderID, key.SessionID, ttl)
	case PhaseRunning:
		sandbox, err = provider.Connect(ctx, doc.State.ProviderID)
	}
	if err != nil {
		return err
	}
	if sandbox == nil || !validID(sandbox.ID()) || (!create && sandbox.ID() != doc.State.ProviderID) {
		return ErrUnready
	}
	if create {
		doc.State.ProviderID = sandbox.ID()
		doc, err = c.store.CompareAndSwap(ctx, key, doc.Revision, doc.State)
		if err != nil {
			return err
		}
		if archive := doc.State.Archive; archive != nil {
			files, err := archives.Load(ctx, archive.ObjectKey, archive.SHA256, localArchiveLimits)
			if err != nil {
				return err
			}
			if err := validateArchiveFiles(files, localArchiveLimits); err != nil {
				return err
			}
			for _, file := range files {
				if err := sandbox.Write(ctx, "/workspace/"+file.Path, file.Data); err != nil {
					return err
				}
			}
		}
	}
	if doc.State.Lifecycle.Phase != PhaseRunning {
		doc.State.Lifecycle.RunStartedAt = now
		doc.State.Lifecycle.LeaseExpiresAt = now.Add(ttl)
	}
	doc.State.Lifecycle.Phase = PhaseRunning
	runErr := run(sandbox)
	if runErr != nil {
		doc.State.Lifecycle.TaskLeaseUncertain = true
	}
	doc.State.Lifecycle.OperationInFlight = false
	update, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if _, err := c.store.CompareAndSwap(update, key, doc.Revision, doc.State); err != nil {
		return fmt.Errorf("record tool completion: %w", err)
	}
	return runErr
}
