package sessioncube

import (
	"context"
	"errors"
)

const fleetRecordID = "_polyagent_fleet"

// The reserved row shares the existing CAS table. Its holder is a unique
// allocation identifier. Uncertain provider outcomes must retain the slot.
func ReserveFleet(ctx context.Context, store WorkspaceStore, deployment, holder string) error {
	if !validID(holder) {
		return ErrInvalid
	}
	key := WorkspaceKey{DeploymentID: deployment, SessionID: fleetRecordID, OwnerID: fleetRecordID}
	row, err := store.Load(ctx, key)
	if errors.Is(err, ErrNotFound) {
		row.State.Lifecycle = LifecycleRecord{Phase: PhaseReleased, PolicyRevision: "1", WorkspaceGeneration: 1}
	} else if err != nil {
		return err
	}
	if row.State.ProviderID != "" {
		return ErrLimit
	}
	row.State.ProviderID = holder
	_, err = store.CompareAndSwap(ctx, key, row.Revision, row.State)
	if errors.Is(err, ErrConflict) {
		return ErrLimit
	}
	return err
}

func ReleaseFleet(ctx context.Context, store WorkspaceStore, deployment, holder string) error {
	if !validID(holder) {
		return ErrInvalid
	}
	key := WorkspaceKey{DeploymentID: deployment, SessionID: fleetRecordID, OwnerID: fleetRecordID}
	row, err := store.Load(ctx, key)
	if err != nil {
		return err
	}
	if row.State.ProviderID != holder {
		return ErrConflict
	}
	row.State.ProviderID = ""
	_, err = store.CompareAndSwap(ctx, key, row.Revision, row.State)
	return err
}
