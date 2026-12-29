package sessioncube

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"sync"
	"time"
)

// Controller serializes work within each workspace locally. Database CAS and
// the reservation transaction remain authoritative across processes.
type Controller struct {
	mu         sync.Mutex
	locks      map[WorkspaceKey]*workspaceLock
	store      WorkspaceStore
	deployment string
	policy     LifecyclePolicy
	tasks      *TaskService
	directory  WorkspaceDirectory
}

type workspaceLock struct {
	mu   sync.Mutex
	refs int
}

func NewController(store WorkspaceStore, deployment string, policy LifecyclePolicy) *Controller {
	return &Controller{locks: make(map[WorkspaceKey]*workspaceLock), store: store, deployment: deployment, policy: policy, tasks: NewTaskService(store)}
}

func (c *Controller) lockWorkspace(key WorkspaceKey) func() {
	c.mu.Lock()
	lock := c.locks[key]
	if lock == nil {
		lock = &workspaceLock{}
		c.locks[key] = lock
	}
	lock.refs++
	c.mu.Unlock()
	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		c.mu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(c.locks, key)
		}
		c.mu.Unlock()
	}
}
func (c *Controller) key(session, owner string) WorkspaceKey {
	if session == fleetRecordID || session == policyRecordID {
		session = ""
	}
	return WorkspaceKey{DeploymentID: c.deployment, SessionID: session, OwnerID: owner}
}
func (c *Controller) Status(ctx context.Context, session, owner string) (WorkspaceDocument, error) {
	key, workspace, err := c.sessionKey(ctx, session, owner)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	doc, err := c.store.Load(ctx, key)
	doc.WorkspaceID = workspace
	if doc.State.ClosedSessions[session] {
		doc.State.AdmissionClosed = true
	}
	return doc, err
}
func capability() string {
	var bytes [32]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(bytes[:])
}
func (c *Controller) Begin(ctx context.Context, session, owner, task string, now time.Time) (WorkspaceDocument, error) {
	key, workspace, err := c.sessionKey(ctx, session, owner)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	defer c.lockWorkspace(key)()
	doc, err := c.store.Load(ctx, key)
	if errors.Is(err, ErrNotFound) {
		if workspace != "" {
			return WorkspaceDocument{}, ErrUnready
		}
		if c.directory != nil {
			binding, err := c.BindSession(ctx, session, owner, "")
			if err != nil {
				return WorkspaceDocument{}, err
			}
			key.SessionID = binding.StorageKey
			return c.tasks.BeginForSession(ctx, key, session, task, capability(), now, time.Minute)
		}
		policy, err := c.CurrentOwnerPolicy(ctx, owner)
		if err != nil {
			return WorkspaceDocument{}, err
		}
		if _, err := c.store.CompareAndSwap(ctx, key, 0, WorkspaceState{Policy: policy.Policy, Lifecycle: LifecycleRecord{Phase: PhaseReleased, PolicyRevision: strconv.FormatInt(policy.Revision, 10), WorkspaceGeneration: 1, LastActivityAt: now}}); err != nil {
			return WorkspaceDocument{}, err
		}
		return c.tasks.Begin(ctx, key, task, capability(), now, time.Minute)
	}
	if err != nil {
		return WorkspaceDocument{}, err
	}
	if doc.State.Lifecycle.Phase == PhaseReleased && doc.State.PendingOperation == "" && !doc.State.AdmissionClosed && doc.State.Lifecycle.ActiveTasks == 0 {
		policy, err := c.CurrentOwnerPolicy(ctx, owner)
		if err != nil {
			return WorkspaceDocument{}, err
		}
		revision := strconv.FormatInt(policy.Revision, 10)
		if doc.State.Lifecycle.PolicyRevision != revision {
			doc.State.Policy = policy.Policy
			doc.State.Lifecycle.PolicyRevision = revision
			if _, err := c.store.CompareAndSwap(ctx, key, doc.Revision, doc.State); err != nil {
				return WorkspaceDocument{}, err
			}
		}
	}
	return c.tasks.BeginForSession(ctx, key, session, task, capability(), now, time.Minute)
}
func (c *Controller) Renew(ctx context.Context, session, owner, task, token string, now time.Time) (WorkspaceDocument, error) {
	key, _, err := c.sessionKey(ctx, session, owner)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	defer c.lockWorkspace(key)()
	return c.tasks.RenewForSession(ctx, key, session, task, token, now, time.Minute)
}
func (c *Controller) End(ctx context.Context, session, owner, task, token string, now time.Time) (WorkspaceDocument, error) {
	key, _, err := c.sessionKey(ctx, session, owner)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	defer c.lockWorkspace(key)()
	return c.tasks.EndForSession(ctx, key, session, task, token, now)
}
