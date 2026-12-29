package sessioncube

import (
	"context"
	"time"
)

// TaskService uses the same CAS as lifecycle transitions, so a pause reservation
// and a task admission cannot both win. No provider calls or command replay.
type TaskService struct{ store WorkspaceStore }

func NewTaskService(store WorkspaceStore) *TaskService { return &TaskService{store: store} }

func (s *TaskService) Begin(ctx context.Context, key WorkspaceKey, id, token string, now time.Time, ttl time.Duration) (WorkspaceDocument, error) {
	return s.BeginForSession(ctx, key, key.SessionID, id, token, now, ttl)
}

func (s *TaskService) BeginForSession(ctx context.Context, key WorkspaceKey, session, id, token string, now time.Time, ttl time.Duration) (WorkspaceDocument, error) {
	if !validID(session) {
		return WorkspaceDocument{}, ErrInvalid
	}
	lease, err := BeginTaskLease(id, token, now, ttl)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	doc, err := s.store.Load(ctx, key)
	if err != nil {
		return doc, err
	}
	state := &doc.State
	if state.AdmissionClosed || state.ClosedSessions[session] || state.PendingOperation != "" || state.Lifecycle.OperationInFlight || state.Lifecycle.TaskLeaseUncertain || state.Lifecycle.Phase == PhaseArchiving || state.Lifecycle.Phase == PhaseUnknown {
		return WorkspaceDocument{}, ErrUnready
	}
	if old := state.Task; old != nil {
		if old.TaskID == id {
			if !old.belongsTo(session, key.SessionID) {
				return WorkspaceDocument{}, ErrConflict
			}
			if err := old.Authorize(id, old.Token, now); err != nil {
				return WorkspaceDocument{}, err
			}
			return doc, nil
		}
		if !old.Ended {
			return WorkspaceDocument{}, ErrConflict
		}
	}
	lease.SessionID = session
	state.Task = &lease
	state.Lifecycle.ActiveTasks = 1
	state.Lifecycle.LastActivityAt = now
	return s.store.CompareAndSwap(ctx, key, doc.Revision, *state)
}

func (s *TaskService) Renew(ctx context.Context, key WorkspaceKey, id, token string, now time.Time, ttl time.Duration) (WorkspaceDocument, error) {
	return s.RenewForSession(ctx, key, key.SessionID, id, token, now, ttl)
}

func (s *TaskService) RenewForSession(ctx context.Context, key WorkspaceKey, session, id, token string, now time.Time, ttl time.Duration) (WorkspaceDocument, error) {
	doc, err := s.store.Load(ctx, key)
	if err != nil {
		return doc, err
	}
	if doc.State.AdmissionClosed || doc.State.ClosedSessions[session] || doc.State.Task == nil || !doc.State.Task.belongsTo(session, key.SessionID) {
		return WorkspaceDocument{}, ErrUnready
	}
	if err := doc.State.Task.Renew(id, token, now, ttl); err != nil {
		return WorkspaceDocument{}, err
	}
	return s.store.CompareAndSwap(ctx, key, doc.Revision, doc.State)
}

func (s *TaskService) End(ctx context.Context, key WorkspaceKey, id, token string, now time.Time) (WorkspaceDocument, error) {
	return s.EndForSession(ctx, key, key.SessionID, id, token, now)
}

func (s *TaskService) EndForSession(ctx context.Context, key WorkspaceKey, session, id, token string, now time.Time) (WorkspaceDocument, error) {
	if now.IsZero() {
		return WorkspaceDocument{}, ErrInvalid
	}
	doc, err := s.store.Load(ctx, key)
	if err != nil {
		return doc, err
	}
	if doc.State.Task == nil || !doc.State.Task.belongsTo(session, key.SessionID) {
		return WorkspaceDocument{}, ErrUnready
	}
	if err := doc.State.Task.End(id, token); err != nil {
		return WorkspaceDocument{}, err
	}
	doc.State.Lifecycle.ActiveTasks = 0
	doc.State.Lifecycle.LastActivityAt = now
	// Ending a runtime task alone does not clear uncertain remote command state.
	return s.store.CompareAndSwap(ctx, key, doc.Revision, doc.State)
}
