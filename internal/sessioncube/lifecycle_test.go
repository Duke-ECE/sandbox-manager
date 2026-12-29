package sessioncube

import (
	"errors"
	"testing"
	"time"
)

func TestLifecycleDecisions(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	running := LifecycleRecord{
		Phase: PhaseRunning, PolicyRevision: "revision-1", WorkspaceGeneration: 2,
		LastActivityAt: now.Add(-time.Minute), RunStartedAt: now.Add(-2 * time.Minute),
		LeaseExpiresAt: now.Add(3 * time.Minute),
	}
	sleeping := running
	sleeping.Phase = PhaseSleeping
	sleeping.PausedAt = now.Add(-time.Hour)
	sleeping.RetentionExpiresAt = now.Add(12 * time.Hour)
	archiving := running
	archiving.Phase = PhaseArchiving
	archiving.RecoveryDeadline = now.Add(30 * time.Minute)
	archiving.LeaseExpiresAt = now.Add(5 * time.Minute)
	tests := []struct {
		name   string
		record LifecycleRecord
		change func(*LifecycleRecord)
		want   LifecycleAction
	}{
		{"idle pauses without archive", running, nil, ActionPause},
		{"not yet idle", running, func(r *LifecycleRecord) { r.LastActivityAt = now.Add(-59 * time.Second) }, ActionWait},
		{"model wait is active", running, func(r *LifecycleRecord) { r.ActiveTasks = 1 }, ActionWait},
		{"queued task prevents pause", running, func(r *LifecycleRecord) { r.QueuedTasks = 1 }, ActionWait},
		{"transfer prevents pause", running, func(r *LifecycleRecord) { r.ActiveTransfers = 1 }, ActionWait},
		{"expired heartbeat reconciles", running, func(r *LifecycleRecord) { r.TaskLeaseUncertain = true }, ActionInspect},
		{"renew busy instance", running, func(r *LifecycleRecord) { r.ActiveTasks = 1; r.LeaseExpiresAt = now.Add(time.Minute) }, ActionRenew},
		{"expired provider lease is not a safe renewal", running, func(r *LifecycleRecord) { r.LeaseExpiresAt = now }, ActionInspect},
		{"run ceiling reserves archive time", running, func(r *LifecycleRecord) { r.RunStartedAt = now.Add(-55 * time.Minute); r.ActiveTasks = 1 }, ActionQuiesce},
		{"explicit release quiesces active task", running, func(r *LifecycleRecord) { r.ReleaseRequested = true; r.ActiveTasks = 1 }, ActionQuiesce},
		{"retention expires wakes for archive", sleeping, nil, ActionWakeForArchive},
		{"recent sleep remains asleep", sleeping, func(r *LifecycleRecord) { r.PausedAt = now.Add(-time.Minute) }, ActionWait},
		{"recent task resumes without OSS restore", sleeping, func(r *LifecycleRecord) { r.PausedAt = now.Add(-time.Minute); r.QueuedTasks = 1 }, ActionResume},
		{"due archive takes priority over new task", sleeping, func(r *LifecycleRecord) { r.QueuedTasks = 1 }, ActionWakeForArchive},
		{"provider retention margin forces early archive", sleeping, func(r *LifecycleRecord) {
			r.PausedAt = now.Add(-time.Minute)
			r.RetentionExpiresAt = now.Add(10 * time.Minute)
		}, ActionWakeForArchive},
		{"expired sleep must be reconciled", sleeping, func(r *LifecycleRecord) { r.RetentionExpiresAt = now }, ActionInspect},
		{"release sleeping instance archives", sleeping, func(r *LifecycleRecord) { r.PausedAt = now.Add(-time.Minute); r.ReleaseRequested = true }, ActionWakeForArchive},
		{"archive uncommitted workspace", archiving, nil, ActionArchive},
		{"archive renews before starting near expiry", archiving, func(r *LifecycleRecord) { r.LeaseExpiresAt = now.Add(2 * time.Minute) }, ActionRenew},
		{"archival cannot extend continuous run forever", archiving, func(r *LifecycleRecord) { r.RunStartedAt = now.Add(-59 * time.Minute) }, ActionPreserve},
		{"retry without persisted backoff is uncertain", archiving, func(r *LifecycleRecord) { r.ArchiveAttempts = 1 }, ActionInspect},
		{"old saved generation cannot authorize destroy", archiving, func(r *LifecycleRecord) { r.CommittedArchive = "old-version"; r.CommittedGeneration = 1 }, ActionArchive},
		{"committed frozen workspace can be destroyed", archiving, func(r *LifecycleRecord) { r.CommittedArchive = "version-2"; r.CommittedGeneration = 2 }, ActionDestroy},
		{"generation alone is not a committed archive", archiving, func(r *LifecycleRecord) { r.CommittedGeneration = 2 }, ActionArchive},
		{"retry backoff", archiving, func(r *LifecycleRecord) { r.ArchiveAttempts = 1; r.RetryAt = now.Add(time.Second) }, ActionWait},
		{"retry due", archiving, func(r *LifecycleRecord) { r.ArchiveAttempts = 1; r.RetryAt = now }, ActionArchive},
		{"attempts exhausted preserves unsaved state", archiving, func(r *LifecycleRecord) { r.ArchiveAttempts = 3 }, ActionPreserve},
		{"recovery expired preserves unsaved state", archiving, func(r *LifecycleRecord) { r.RecoveryDeadline = now }, ActionPreserve},
		{"insufficient recovery time does not start upload", archiving, func(r *LifecycleRecord) { r.RecoveryDeadline = now.Add(time.Minute) }, ActionPreserve},
		{"archiving with writer is unsafe", archiving, func(r *LifecycleRecord) { r.ActiveTransfers = 1 }, ActionInspect},
		{"saved archive with active writer cannot be destroyed", archiving, func(r *LifecycleRecord) {
			r.ActiveTasks = 1
			r.CommittedArchive = "version-2"
			r.CommittedGeneration = 2
		}, ActionInspect},
		{"uncertain state never deletes", LifecycleRecord{Phase: PhaseUnknown, PolicyRevision: "revision-1"}, nil, ActionInspect},
		{"released does not allocate on polling", LifecycleRecord{Phase: PhaseReleased, PolicyRevision: "revision-1"}, nil, ActionWait},
		{"in flight operation is not duplicated", archiving, func(r *LifecycleRecord) { r.OperationInFlight = true }, ActionWait},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := tt.record
			if tt.change != nil {
				tt.change(&r)
			}
			before := r
			got, err := PlanLifecycle(now, r, DefaultLifecyclePolicy(), lifecycleLimits())
			if err != nil || got != tt.want {
				t.Fatalf("got %s, %v; want %s", got, err, tt.want)
			}
			if r != before {
				t.Fatal("planning mutated durable input")
			}
		})
	}
}

func TestLifecycleDisabledIdleStillEnforcesRunCeiling(t *testing.T) {
	now := time.Now()
	p := DefaultLifecyclePolicy()
	p.IdlePauseEnabled = false
	r := LifecycleRecord{Phase: PhaseRunning, PolicyRevision: "r1", LastActivityAt: now.Add(-time.Minute), RunStartedAt: now.Add(-2 * time.Minute), LeaseExpiresAt: now.Add(3 * time.Minute)}
	got, err := PlanLifecycle(now, r, p, lifecycleLimits())
	if err != nil || got != ActionWait {
		t.Fatalf("got %s, %v", got, err)
	}
	r.RunStartedAt = now.Add(-time.Hour)
	got, err = PlanLifecycle(now, r, p, lifecycleLimits())
	if err != nil || got != ActionQuiesce {
		t.Fatalf("got %s, %v", got, err)
	}
}

func TestLifecycleRejectsIncompleteRecords(t *testing.T) {
	now := time.Now()
	for _, r := range []LifecycleRecord{
		{},
		{Phase: PhaseRunning, PolicyRevision: "r1"},
		{Phase: PhaseSleeping, PolicyRevision: "r1"},
		{Phase: PhaseArchiving, PolicyRevision: "r1"},
		{Phase: PhaseReleased, PolicyRevision: "r1", ActiveTasks: -1},
	} {
		if _, err := PlanLifecycle(now, r, DefaultLifecyclePolicy(), lifecycleLimits()); !errors.Is(err, ErrInvalid) {
			t.Fatalf("expected invalid record %+v, got %v", r, err)
		}
	}
}
