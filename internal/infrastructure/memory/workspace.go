package memory

import (
	"context"
	"maps"
	"slices"
	"sort"
	"sync"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

type WorkspaceStore struct {
	mu   sync.Mutex
	rows map[[2]string]sessioncube.WorkspaceDocument
}

func NewWorkspaceStore() *WorkspaceStore {
	return &WorkspaceStore{rows: make(map[[2]string]sessioncube.WorkspaceDocument)}
}
func clone(row sessioncube.WorkspaceDocument) sessioncube.WorkspaceDocument {
	row.State.ClosedSessions = maps.Clone(row.State.ClosedSessions)
	row.State.PolicyHistory = slices.Clone(row.State.PolicyHistory)
	row.State.Operations = maps.Clone(row.State.Operations)
	if row.State.Task != nil {
		task := *row.State.Task
		row.State.Task = &task
	}
	if row.State.Archive != nil {
		m := *row.State.Archive
		row.State.Archive = &m
	}
	return row
}
func (s *WorkspaceStore) Load(ctx context.Context, key sessioncube.WorkspaceKey) (sessioncube.WorkspaceDocument, error) {
	if err := ctx.Err(); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	if err := key.Validate(); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.rows[[2]string{key.DeploymentID, key.SessionID}]
	if !ok || row.OwnerID != key.OwnerID {
		return sessioncube.WorkspaceDocument{}, sessioncube.ErrNotFound
	}
	return clone(row), nil
}
func (s *WorkspaceStore) CompareAndSwap(ctx context.Context, key sessioncube.WorkspaceKey, revision int64, state sessioncube.WorkspaceState) (sessioncube.WorkspaceDocument, error) {
	if err := ctx.Err(); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	if err := sessioncube.ValidateWorkspaceWrite(key, revision, state); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id := [2]string{key.DeploymentID, key.SessionID}
	row, exists := s.rows[id]
	if (!exists && revision != 0) || (exists && (row.Revision != revision || row.OwnerID != key.OwnerID)) {
		return sessioncube.WorkspaceDocument{}, sessioncube.ErrConflict
	}
	row = sessioncube.WorkspaceDocument{WorkspaceKey: key, Revision: revision + 1, State: state}
	s.rows[id] = clone(row)
	return clone(row), nil
}

func (s *WorkspaceStore) ReserveWorkspace(ctx context.Context, key sessioncube.WorkspaceKey, revision int64, state sessioncube.WorkspaceState) (sessioncube.WorkspaceDocument, error) {
	if err := ctx.Err(); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	if err := sessioncube.ValidateWorkspaceReservation(key, revision, state); err != nil {
		return sessioncube.WorkspaceDocument{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	id := [2]string{key.DeploymentID, key.SessionID}
	row, exists := s.rows[id]
	if !exists || row.WorkspaceKey != key || row.Revision != revision || row.State.AllocationID != "" ||
		row.State.ProviderID != "" || row.State.Lifecycle.OperationInFlight {
		return sessioncube.WorkspaceDocument{}, sessioncube.ErrConflict
	}
	limit := s.rows[[2]string{key.DeploymentID, "_polyagent_policy"}].State.Policy.MaxAllocatedInstances
	if limit > 0 {
		var used int64
		for _, row := range s.rows {
			if row.DeploymentID == key.DeploymentID && row.State.AllocationID != "" {
				used++
			}
		}
		if used >= limit {
			return sessioncube.WorkspaceDocument{}, sessioncube.ErrCapacity
		}
	}
	row.State = state
	row.Revision++
	s.rows[id] = clone(row)
	return clone(row), nil
}
func (s *WorkspaceStore) List(ctx context.Context, deployment, after string, limit int) ([]sessioncube.WorkspaceDocument, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := sessioncube.ValidateWorkspacePage(deployment, after, limit); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows := make([]sessioncube.WorkspaceDocument, 0)
	for _, row := range s.rows {
		if row.DeploymentID == deployment && row.SessionID > after {
			rows = append(rows, clone(row))
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].SessionID < rows[j].SessionID })
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}
