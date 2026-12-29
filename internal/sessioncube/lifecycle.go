package sessioncube

import (
	"fmt"
	"time"
)

// LifecyclePhase is a target lifecycle projection, separate from the existing
// pilot's State and its released v3 wire contract.
type LifecyclePhase string

const (
	PhaseRunning   LifecyclePhase = "running"
	PhaseSleeping  LifecyclePhase = "sleeping"
	PhaseArchiving LifecyclePhase = "archiving"
	PhaseReleased  LifecyclePhase = "released"
	PhaseUnknown   LifecyclePhase = "unknown"
)

type LifecycleAction string

const (
	ActionWait           LifecycleAction = "wait"
	ActionInspect        LifecycleAction = "inspect"
	ActionPause          LifecycleAction = "pause"
	ActionResume         LifecycleAction = "resume"
	ActionRenew          LifecycleAction = "renew"
	ActionQuiesce        LifecycleAction = "quiesce_for_archive"
	ActionWakeForArchive LifecycleAction = "wake_for_archive"
	ActionArchive        LifecycleAction = "archive"
	ActionDestroy        LifecycleAction = "destroy"
	ActionPreserve       LifecycleAction = "preserve_unsaved"
)

// LifecycleRecord is read from durable state by the future scheduler. Tasks
// include model waits; browser polling must not update LastActivityAt. Archive
// completion must commit both version and workspace generation atomically.
type LifecycleRecord struct {
	Phase               LifecyclePhase
	PolicyRevision      string
	WorkspaceGeneration uint64
	CommittedGeneration uint64
	CommittedArchive    string
	LastActivityAt      time.Time
	RunStartedAt        time.Time
	LeaseExpiresAt      time.Time
	PausedAt            time.Time
	RetentionExpiresAt  time.Time
	RecoveryDeadline    time.Time
	RetryAt             time.Time
	ActiveTasks         int
	QueuedTasks         int
	ActiveTransfers     int
	ArchiveAttempts     int64
	TaskLeaseUncertain  bool
	ReleaseRequested    bool
	OperationInFlight   bool
}

// PlanLifecycle is side-effect free. It does not allocate, resume, upload or
// delete resources. The eventual executor must acquire a durable fenced lease,
// recheck generation/policy/task state, reserve quota, and persist the operation
// before acting. A plan alone is never authority to destroy an instance.
func PlanLifecycle(now time.Time, r LifecycleRecord, p LifecyclePolicy, limits LifecycleLimits) (LifecycleAction, error) {
	if err := p.Validate(limits); err != nil {
		return ActionInspect, err
	}
	if now.IsZero() || r.PolicyRevision == "" || r.ActiveTasks < 0 || r.QueuedTasks < 0 || r.ActiveTransfers < 0 || r.ArchiveAttempts < 0 {
		return ActionInspect, fmt.Errorf("%w: missing revision/time or negative lifecycle counters", ErrInvalid)
	}
	seconds := func(v int64) time.Duration { return time.Duration(v) * time.Second }
	switch r.Phase {
	case PhaseRunning:
		if r.LastActivityAt.IsZero() || r.RunStartedAt.IsZero() || r.LeaseExpiresAt.IsZero() || r.LastActivityAt.After(now) || r.RunStartedAt.After(now) {
			return ActionInspect, fmt.Errorf("%w: running instance requires valid activity, run and lease times", ErrInvalid)
		}
	case PhaseSleeping:
		if r.PausedAt.IsZero() || r.PausedAt.After(now) || r.RetentionExpiresAt.IsZero() {
			return ActionInspect, fmt.Errorf("%w: sleeping instance requires pause and provider retention times", ErrInvalid)
		}
	case PhaseArchiving:
		if r.RecoveryDeadline.IsZero() || r.LeaseExpiresAt.IsZero() || r.RunStartedAt.IsZero() || r.RunStartedAt.After(now) {
			return ActionInspect, fmt.Errorf("%w: archival requires original recovery and provider lease deadlines", ErrInvalid)
		}
	case PhaseReleased, PhaseUnknown:
	default:
		return ActionInspect, fmt.Errorf("%w: unsupported lifecycle phase", ErrInvalid)
	}
	if r.TaskLeaseUncertain || r.Phase == PhaseUnknown {
		return ActionInspect, nil
	}
	// Operation workers own their bounded renewals while executing; the planner
	// never starts a second operation over an already-held operation lease.
	if r.OperationInFlight {
		return ActionWait, nil
	}
	switch r.Phase {
	case PhaseRunning:
		if !now.Before(r.LeaseExpiresAt) {
			return ActionInspect, nil
		}
		if r.ReleaseRequested || !now.Before(r.RunStartedAt.Add(seconds(p.MaxContinuousRunSeconds-p.archiveBudgetSeconds()))) {
			return ActionQuiesce, nil
		}
		if r.ActiveTasks == 0 && r.QueuedTasks == 0 && r.ActiveTransfers == 0 && p.IdlePauseEnabled && !now.Before(r.LastActivityAt.Add(seconds(p.IdleTimeoutSeconds))) {
			return ActionPause, nil
		}
		if !now.Before(r.LeaseExpiresAt.Add(-seconds(p.RenewBeforeExpirySeconds))) {
			return ActionRenew, nil
		}
	case PhaseSleeping:
		if !now.Before(r.RetentionExpiresAt) || r.ActiveTasks > 0 || r.ActiveTransfers > 0 {
			return ActionInspect, nil
		}
		if r.ReleaseRequested || !now.Before(r.PausedAt.Add(seconds(p.SleepRetentionSeconds))) || !now.Before(r.RetentionExpiresAt.Add(-seconds(p.ProviderExpiryMarginSeconds))) {
			return ActionWakeForArchive, nil
		}
		if r.QueuedTasks > 0 {
			return ActionResume, nil
		}
	case PhaseArchiving:
		if !now.Before(r.LeaseExpiresAt) || r.ActiveTasks > 0 || r.ActiveTransfers > 0 {
			return ActionInspect, nil
		}
		if r.CommittedArchive != "" && r.CommittedGeneration == r.WorkspaceGeneration {
			return ActionDestroy, nil
		}
		attemptEnd := now.Add(seconds(p.ArchiveTimeoutSeconds + p.ReconcileIntervalSeconds))
		if r.ArchiveAttempts >= p.ArchiveMaxAttempts || attemptEnd.After(r.RecoveryDeadline) || attemptEnd.After(r.RunStartedAt.Add(seconds(p.MaxContinuousRunSeconds))) {
			return ActionPreserve, nil
		}
		if r.ArchiveAttempts > 0 && r.RetryAt.IsZero() {
			return ActionInspect, nil
		}
		if now.Before(r.RetryAt) {
			return ActionWait, nil
		}
		if r.LeaseExpiresAt.Sub(now) < seconds(p.ArchiveTimeoutSeconds+p.RenewBeforeExpirySeconds+p.ReconcileIntervalSeconds) {
			return ActionRenew, nil
		}
		return ActionArchive, nil
	}
	return ActionWait, nil
}
