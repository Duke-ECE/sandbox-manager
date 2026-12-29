package sessioncube

import (
	"context"
	"errors"
	"regexp"
	"strconv"
)

type WorkspaceBinding struct {
	WorkspaceID string `json:"workspace_id"`
	StorageKey  string `json:"storage_key"`
}

type WorkspaceDirectory interface {
	Resolve(context.Context, WorkspaceKey) (WorkspaceBinding, error)
	Bind(context.Context, WorkspaceKey, string, WorkspaceState) (WorkspaceBinding, error)
	ListOwned(context.Context, string, string, string, int) ([]WorkspaceBinding, error)
}

var workspaceIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func ValidWorkspaceID(id string) bool { return workspaceIDPattern.MatchString(id) }

func (c *Controller) SetDirectory(directory WorkspaceDirectory) { c.directory = directory }

func (c *Controller) BindSession(ctx context.Context, session, owner, requested string) (WorkspaceBinding, error) {
	key := c.key(session, owner)
	if c.directory == nil || key.Validate() != nil || (requested != "" && !ValidWorkspaceID(requested)) {
		return WorkspaceBinding{}, ErrInvalid
	}
	policy, err := c.CurrentOwnerPolicy(ctx, owner)
	if err != nil {
		return WorkspaceBinding{}, err
	}
	return c.directory.Bind(ctx, key, requested, WorkspaceState{
		Policy:    policy.Policy,
		Lifecycle: LifecycleRecord{Phase: PhaseReleased, WorkspaceGeneration: 1, PolicyRevision: strconv.FormatInt(policy.Revision, 10)},
	})
}

func (c *Controller) ListOwned(ctx context.Context, owner, after string, limit int) ([]WorkspaceBinding, error) {
	if c.directory == nil || !validID(owner) || (after != "" && !ValidWorkspaceID(after)) || limit < 1 || limit > 100 {
		return nil, ErrInvalid
	}
	return c.directory.ListOwned(ctx, c.deployment, owner, after, limit)
}

func (c *Controller) sessionKey(ctx context.Context, session, owner string) (WorkspaceKey, string, error) {
	key := c.key(session, owner)
	if err := key.Validate(); err != nil {
		return key, "", err
	}
	if c.directory == nil {
		return key, "", nil
	}
	binding, err := c.directory.Resolve(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return key, "", nil
	}
	if err != nil {
		return key, "", err
	}
	key.SessionID = binding.StorageKey
	return key, binding.WorkspaceID, key.Validate()
}
