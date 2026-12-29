package sessioncube

import (
	"context"
	"errors"
	"strconv"
	"time"
)

const policyRecordID = "_polyagent_policy"

type PolicyRevision struct {
	Revision  int64           `json:"revision"`
	Policy    LifecyclePolicy `json:"policy"`
	Actor     string          `json:"actor"`
	RequestID string          `json:"request_id"`
	At        time.Time       `json:"at"`
}

func (c *Controller) policyHistory(ctx context.Context) (WorkspaceDocument, []PolicyRevision, error) {
	key := WorkspaceKey{DeploymentID: c.deployment, SessionID: policyRecordID, OwnerID: policyRecordID}
	row, err := c.store.Load(ctx, key)
	if errors.Is(err, ErrNotFound) {
		row = WorkspaceDocument{WorkspaceKey: key, State: WorkspaceState{
			Lifecycle: LifecycleRecord{Phase: PhaseReleased, WorkspaceGeneration: 1, PolicyRevision: "1"},
		}}
		return row, []PolicyRevision{{Revision: 1, Policy: c.policy}}, nil
	}
	if err != nil {
		return row, nil, err
	}
	if len(row.State.PolicyHistory) == 0 {
		return row, nil, ErrUnready
	}
	return row, row.State.PolicyHistory, nil
}

func (c *Controller) CurrentPolicy(ctx context.Context) (PolicyRevision, error) {
	_, history, err := c.policyHistory(ctx)
	if err != nil {
		return PolicyRevision{}, err
	}
	return history[len(history)-1], nil
}

func (c *Controller) UpdatePolicy(ctx context.Context, actor, id string, expected int64, policy LifecyclePolicy, now time.Time) (PolicyRevision, error) {
	if !validID(actor) || !validID(id) || now.IsZero() {
		return PolicyRevision{}, ErrInvalid
	}
	row, history, err := c.policyHistory(ctx)
	if err != nil {
		return PolicyRevision{}, err
	}
	for _, prior := range history {
		if prior.RequestID == id {
			if prior.Actor != actor || prior.Policy != policy || prior.Revision != expected+1 {
				return PolicyRevision{}, ErrRequestReuse
			}
			return prior, nil
		}
	}
	current := history[len(history)-1]
	if current.Revision != expected {
		return PolicyRevision{}, ErrConflict
	}
	if len(history) >= 64 {
		return PolicyRevision{}, ErrLimit
	}
	// Only settings consumed by the local lifecycle may change. This protects
	// provider ceilings and avoids pretending unsupported settings take effect.
	fixed := policy
	fixed.MaxAllocatedInstances = current.Policy.MaxAllocatedInstances
	fixed.IdlePauseEnabled = current.Policy.IdlePauseEnabled
	fixed.IdleTimeoutSeconds = current.Policy.IdleTimeoutSeconds
	fixed.SleepRetentionSeconds = current.Policy.SleepRetentionSeconds
	fixed.ProviderLeaseSeconds = current.Policy.ProviderLeaseSeconds
	fixed.ArchiveTimeoutSeconds = current.Policy.ArchiveTimeoutSeconds
	if fixed != current.Policy {
		return PolicyRevision{}, ErrInvalid
	}
	if policy.IdleTimeoutSeconds < 5 || policy.IdleTimeoutSeconds > 300 || policy.SleepRetentionSeconds < 60 ||
		policy.ArchiveTimeoutSeconds < 15 || policy.ArchiveTimeoutSeconds > 120 ||
		policy.Validate(LifecycleLimits{MaxLeaseSeconds: 300, MaxSleepSeconds: 86400, MaxRunSeconds: 3600, MaxArchiveAttempts: 3}) != nil {
		return PolicyRevision{}, ErrInvalid
	}
	next := PolicyRevision{Revision: current.Revision + 1, Policy: policy, Actor: actor, RequestID: id, At: now}
	row.State.PolicyHistory = append(history, next)
	row.State.Policy = policy
	row.State.Lifecycle.PolicyRevision = strconv.FormatInt(next.Revision, 10)
	_, err = c.store.CompareAndSwap(ctx, row.WorkspaceKey, row.Revision, row.State)
	if err != nil {
		return PolicyRevision{}, err
	}
	return next, nil
}
