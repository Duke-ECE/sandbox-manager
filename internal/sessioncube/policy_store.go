package sessioncube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"time"
)

const policyRecordID = "_polyagent_policy"
const ownerPolicyRecordPrefix = "_polyagent_owner_policy_"

type PolicyRevision struct {
	Revision  int64           `json:"revision"`
	Policy    LifecyclePolicy `json:"policy"`
	Actor     string          `json:"actor"`
	RequestID string          `json:"request_id"`
	At        time.Time       `json:"at"`
}

func ownerPolicyRecordID(owner string) string {
	sum := sha256.Sum256([]byte(owner))
	return ownerPolicyRecordPrefix + hex.EncodeToString(sum[:])
}

// deploymentPolicyHistory is the deployment-wide default policy. It is
// configured by the deployment, not edited through a browser administrator
// screen. The legacy row remains readable so existing defaults survive rollout.
func (c *Controller) deploymentPolicyHistory(ctx context.Context) (WorkspaceDocument, []PolicyRevision, error) {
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
	_, history, err := c.deploymentPolicyHistory(ctx)
	if err != nil {
		return PolicyRevision{}, err
	}
	return history[len(history)-1], nil
}

func (c *Controller) ownerPolicyHistory(ctx context.Context, owner string) (WorkspaceDocument, []PolicyRevision, error) {
	if !validID(owner) {
		return WorkspaceDocument{}, nil, ErrInvalid
	}
	key := WorkspaceKey{DeploymentID: c.deployment, SessionID: ownerPolicyRecordID(owner), OwnerID: owner}
	row, err := c.store.Load(ctx, key)
	if errors.Is(err, ErrNotFound) {
		deployment, err := c.CurrentPolicy(ctx)
		if err != nil {
			return WorkspaceDocument{}, nil, err
		}
		row = WorkspaceDocument{WorkspaceKey: key, State: WorkspaceState{
			Lifecycle: LifecycleRecord{Phase: PhaseReleased, WorkspaceGeneration: 1, PolicyRevision: "1"},
		}}
		return row, []PolicyRevision{{Revision: 1, Policy: deployment.Policy}}, nil
	}
	if err != nil {
		return row, nil, err
	}
	if len(row.State.PolicyHistory) == 0 {
		return row, nil, ErrUnready
	}
	return row, row.State.PolicyHistory, nil
}

// mergeOwnerPolicy keeps only the user-editable fields from the owner policy.
// Deployment capacity, provider leases, archive timeouts and every other
// internal limit remain authoritative.
func mergeOwnerPolicy(owner, deployment LifecyclePolicy) LifecyclePolicy {
	merged := deployment
	merged.IdlePauseEnabled = owner.IdlePauseEnabled
	merged.IdleTimeoutSeconds = owner.IdleTimeoutSeconds
	merged.SleepRetentionSeconds = owner.SleepRetentionSeconds
	return merged
}

// CurrentOwnerPolicy returns one owner's effective policy. Deployment fields
// are overlaid on every read so deployment configuration changes reach new
// allocations while the owner keeps their own editable choices.
func (c *Controller) CurrentOwnerPolicy(ctx context.Context, owner string) (PolicyRevision, error) {
	_, history, err := c.ownerPolicyHistory(ctx, owner)
	if err != nil {
		return PolicyRevision{}, err
	}
	deployment, err := c.CurrentPolicy(ctx)
	if err != nil {
		return PolicyRevision{}, err
	}
	latest := history[len(history)-1]
	latest.Policy = mergeOwnerPolicy(latest.Policy, deployment.Policy)
	return latest, nil
}

// UpdateOwnerPolicy creates a new owner-scoped revision. Deployment-owned
// fields are taken from deployment configuration even if the caller supplied
// different values.
func (c *Controller) UpdateOwnerPolicy(ctx context.Context, owner, id string, expected int64, policy LifecyclePolicy, now time.Time) (PolicyRevision, error) {
	if !validID(owner) || !validID(id) || now.IsZero() {
		return PolicyRevision{}, ErrInvalid
	}
	row, history, err := c.ownerPolicyHistory(ctx, owner)
	if err != nil {
		return PolicyRevision{}, err
	}
	deployment, err := c.CurrentPolicy(ctx)
	if err != nil {
		return PolicyRevision{}, err
	}
	merged := mergeOwnerPolicy(policy, deployment.Policy)
	for _, prior := range history {
		if prior.RequestID == id {
			if prior.Actor != owner || prior.Policy != merged || prior.Revision != expected+1 {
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
	if merged.IdleTimeoutSeconds < 5 || merged.IdleTimeoutSeconds > 300 || merged.SleepRetentionSeconds < 60 ||
		merged.SleepRetentionSeconds > 84000 || merged.ArchiveTimeoutSeconds < 15 || merged.ArchiveTimeoutSeconds > 120 ||
		merged.Validate(LifecycleLimits{MaxLeaseSeconds: 300, MaxSleepSeconds: 86400, MaxRunSeconds: 3600, MaxArchiveAttempts: 3}) != nil {
		return PolicyRevision{}, ErrInvalid
	}
	next := PolicyRevision{Revision: current.Revision + 1, Policy: merged, Actor: owner, RequestID: id, At: now}
	row.State.PolicyHistory = append(history, next)
	row.State.Policy = merged
	row.State.Lifecycle.PolicyRevision = strconv.FormatInt(next.Revision, 10)
	if _, err := c.store.CompareAndSwap(ctx, row.WorkspaceKey, row.Revision, row.State); err != nil {
		return PolicyRevision{}, err
	}
	return next, nil
}

func (c *Controller) UpdatePolicy(ctx context.Context, actor, id string, expected int64, policy LifecyclePolicy, now time.Time) (PolicyRevision, error) {
	if !validID(actor) || !validID(id) || now.IsZero() {
		return PolicyRevision{}, ErrInvalid
	}
	row, history, err := c.deploymentPolicyHistory(ctx)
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
