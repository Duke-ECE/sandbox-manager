package sessioncube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"
)

type WorkspaceAction string

const (
	PauseWorkspace   WorkspaceAction = "pause"
	ResumeWorkspace  WorkspaceAction = "resume"
	ReleaseWorkspace WorkspaceAction = "release"
	EndWorkspace     WorkspaceAction = "end_session"
)

const (
	OperationPending   = "pending"
	OperationRunning   = "running"
	OperationSucceeded = "succeeded"
	OperationFailed    = "failed"
)

var ErrRequestReuse = errors.New("workspace request ID already used with different parameters")

type WorkspaceOperation struct {
	ID          string          `json:"id"`
	Action      WorkspaceAction `json:"action"`
	Generation  uint64          `json:"generation"`
	State       string          `json:"state"`
	CreatedAt   time.Time       `json:"created_at"`
	CompletedAt time.Time       `json:"completed_at,omitempty"`
}

func (c *Controller) RequestAction(ctx context.Context, session, owner, id string, generation uint64, action WorkspaceAction, now time.Time) (WorkspaceOperation, error) {
	return c.requestAction(ctx, c.key(session, owner), session, id, generation, action, now)
}

func (c *Controller) RequestSessionAction(ctx context.Context, session, owner, id string, generation uint64, action WorkspaceAction, now time.Time) (WorkspaceOperation, error) {
	key, _, err := c.sessionKey(ctx, session, owner)
	if err != nil {
		return WorkspaceOperation{}, err
	}
	return c.requestAction(ctx, key, session, id, generation, action, now)
}

func (c *Controller) requestAction(ctx context.Context, key WorkspaceKey, session, id string, generation uint64, action WorkspaceAction, now time.Time) (WorkspaceOperation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !validID(id) || len(id) > 64 || now.IsZero() {
		return WorkspaceOperation{}, ErrInvalid
	}
	switch action {
	case PauseWorkspace, ResumeWorkspace, ReleaseWorkspace, EndWorkspace:
	default:
		return WorkspaceOperation{}, ErrInvalid
	}
	doc, err := c.store.Load(ctx, key)
	if errors.Is(err, ErrNotFound) && action == EndWorkspace && generation == 0 {
		doc, err = c.store.CompareAndSwap(ctx, key, 0, WorkspaceState{
			Policy: c.policy, Lifecycle: LifecycleRecord{Phase: PhaseReleased, WorkspaceGeneration: 1, PolicyRevision: "1"},
		})
	}
	if err != nil {
		return WorkspaceOperation{}, err
	}
	state := &doc.State
	if state.Shared && action == EndWorkspace {
		hash := sha256.Sum256([]byte(session + "\x00" + id))
		id = hex.EncodeToString(hash[:])
	}
	if prior, ok := state.Operations[id]; ok {
		if prior.Generation != generation || prior.Action != action {
			return WorkspaceOperation{}, ErrRequestReuse
		}
		return prior, nil
	}
	record := state.Lifecycle
	if record.WorkspaceGeneration != generation && !(action == EndWorkspace && generation == 0 && doc.State.ProviderID == "" && record.WorkspaceGeneration == 1) {
		return WorkspaceOperation{}, ErrConflict
	}
	if state.Shared && action == EndWorkspace {
		if state.ClosedSessions == nil {
			state.ClosedSessions = make(map[string]bool)
		}
		if state.Operations == nil {
			state.Operations = make(map[string]WorkspaceOperation)
		}
		op := WorkspaceOperation{ID: id, Generation: generation, Action: action, State: OperationSucceeded, CreatedAt: now, CompletedAt: now}
		state.ClosedSessions[session] = true
		state.Operations[id] = op
		if _, err := c.store.CompareAndSwap(ctx, key, doc.Revision, *state); err != nil {
			return WorkspaceOperation{}, err
		}
		return op, nil
	}
	if state.PendingOperation != "" || (action != EndWorkspace && (record.OperationInFlight || record.TaskLeaseUncertain || record.ActiveTasks != 0 || record.ActiveTransfers != 0 || record.QueuedTasks != 0)) {
		return WorkspaceOperation{}, ErrUnready
	}
	if len(state.Operations) >= 64 {
		return WorkspaceOperation{}, ErrLimit
	}
	if state.Operations == nil {
		state.Operations = make(map[string]WorkspaceOperation)
	}
	op := WorkspaceOperation{ID: id, Generation: generation, Action: action, State: OperationPending, CreatedAt: now}
	state.Operations[id] = op
	state.PendingOperation = id
	if action == EndWorkspace {
		state.AdmissionClosed = true
	}
	if _, err := c.store.CompareAndSwap(ctx, key, doc.Revision, *state); err != nil {
		return WorkspaceOperation{}, err
	}
	return op, nil
}

// RunPendingActions claims each persisted request through CAS before running
// provider calls. A restarted worker never replays an operation left running.
func (c *Controller) RunPendingActions(ctx context.Context, provider ManagedProvider, exporter WorkspaceExporter, writer ArchiveWriter, prefix string, now time.Time) error {
	for after := ""; ; {
		rows, err := c.store.List(ctx, c.deployment, after, 100)
		if err != nil {
			return err
		}
		for _, doc := range rows {
			op := doc.State.Operations[doc.State.PendingOperation]
			if op.State != OperationPending {
				continue
			}
			record := doc.State.Lifecycle
			if op.Action == EndWorkspace && (record.ActiveTasks != 0 || record.ActiveTransfers != 0 || record.OperationInFlight || record.TaskLeaseUncertain) {
				continue
			}
			op.State = OperationRunning
			doc.State.Operations[op.ID] = op
			_, err := c.store.CompareAndSwap(ctx, doc.WorkspaceKey, doc.Revision, doc.State)
			if errors.Is(err, ErrConflict) {
				continue
			}
			if err != nil {
				return err
			}
			operation, cancel := context.WithTimeout(ctx, 150*time.Second)
			switch op.Action {
			case PauseWorkspace:
				_, err = c.Pause(operation, doc.SessionID, doc.OwnerID, op.Generation, provider, now)
			case ResumeWorkspace:
				err = c.resume(operation, doc.WorkspaceKey, op.Generation, provider, now)
			case ReleaseWorkspace, EndWorkspace:
				_, err = c.Release(operation, doc.SessionID, doc.OwnerID, record.WorkspaceGeneration, provider, exporter, writer, prefix, now)
			default:
				err = ErrInvalid
			}
			cancel()
			op.State = OperationSucceeded
			if err != nil {
				op.State = OperationFailed
			}
			op.CompletedAt = time.Now().UTC()
			if err := c.completeAction(ctx, doc.WorkspaceKey, op); err != nil {
				return err
			}
		}
		if len(rows) < 100 {
			return nil
		}
		after = rows[len(rows)-1].SessionID
	}
}

func (c *Controller) completeAction(ctx context.Context, key WorkspaceKey, op WorkspaceOperation) error {
	update, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	doc, err := c.store.Load(update, key)
	if err != nil {
		return err
	}
	if doc.State.PendingOperation != op.ID || doc.State.Operations[op.ID].State != OperationRunning {
		return ErrConflict
	}
	doc.State.Operations[op.ID] = op
	doc.State.PendingOperation = ""
	_, err = c.store.CompareAndSwap(update, key, doc.Revision, doc.State)
	return err
}

func (c *Controller) resume(ctx context.Context, key WorkspaceKey, generation uint64, provider ManagedProvider, now time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	doc, err := c.store.Load(ctx, key)
	if err != nil {
		return err
	}
	record := &doc.State.Lifecycle
	if record.WorkspaceGeneration != generation {
		return ErrConflict
	}
	if doc.State.AdmissionClosed || record.Phase != PhaseSleeping || record.OperationInFlight || record.ActiveTasks != 0 || doc.State.ProviderID == "" {
		return ErrUnready
	}
	seconds := doc.State.Policy.ProviderLeaseSeconds
	if seconds < 1 || seconds > 300 {
		return ErrInvalid
	}
	ttl := time.Duration(seconds) * time.Second
	record.OperationInFlight = true
	doc, err = c.store.CompareAndSwap(ctx, key, doc.Revision, doc.State)
	if err != nil {
		return err
	}
	instance, err := provider.ResumeManaged(ctx, doc.State.ProviderID, doc.SessionID, ttl)
	if err != nil {
		return err
	}
	if instance == nil || instance.ID() != doc.State.ProviderID {
		return ErrUnready
	}
	doc.State.Lifecycle.OperationInFlight = false
	doc.State.Lifecycle.Phase = PhaseRunning
	doc.State.Lifecycle.LastActivityAt = now
	doc.State.Lifecycle.RunStartedAt = now
	doc.State.Lifecycle.LeaseExpiresAt = now.Add(ttl)
	_, err = c.store.CompareAndSwap(ctx, key, doc.Revision, doc.State)
	return err
}
