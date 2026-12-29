package sessioncube

import (
	"context"
	"errors"
	"strconv"
	"time"
)

func (c *Controller) QueueExpiredSleep(ctx context.Context, now time.Time) error {
	for after := ""; ; {
		rows, err := c.store.List(ctx, c.deployment, after, 100)
		if err != nil {
			return err
		}
		for _, doc := range rows {
			r, p := doc.State.Lifecycle, doc.State.Policy
			if r.Phase != PhaseSleeping || r.PausedAt.IsZero() || p.SleepRetentionSeconds <= 0 || p.SleepRetentionSeconds > 31536000 {
				continue
			}
			if now.Before(r.PausedAt.Add(time.Duration(p.SleepRetentionSeconds) * time.Second)) {
				continue
			}
			id := "_sleep_" + strconv.FormatInt(r.PausedAt.UnixNano(), 10)
			_, err := c.RequestAction(ctx, doc.SessionID, doc.OwnerID, id, r.WorkspaceGeneration, ReleaseWorkspace, now)
			if err != nil && !errors.Is(err, ErrConflict) && !errors.Is(err, ErrUnready) {
				return err
			}
		}
		if len(rows) < 100 {
			return nil
		}
		after = rows[len(rows)-1].SessionID
	}
}

// PauseIdle is one bounded scheduler pass; ownership and activity are rechecked
// by Pause under CAS after enumeration. Read-only page polling never touches
// activity. This pass does not handle retention archival or claim full recovery.
func (c *Controller) PauseIdle(ctx context.Context, provider PauseProvider, now time.Time) error {
	if provider == nil || now.IsZero() {
		return ErrInvalid
	}
	after := ""
	for {
		rows, err := c.store.List(ctx, c.deployment, after, 100)
		if err != nil {
			return err
		}
		for _, doc := range rows {
			r, p := doc.State.Lifecycle, doc.State.Policy
			if doc.State.PendingOperation != "" || r.Phase != PhaseRunning || !p.IdlePauseEnabled || r.LastActivityAt.IsZero() || p.IdleTimeoutSeconds <= 0 || p.IdleTimeoutSeconds > 31536000 || r.ActiveTasks != 0 || r.QueuedTasks != 0 || r.ActiveTransfers != 0 || r.TaskLeaseUncertain || r.OperationInFlight {
				continue
			}
			if now.Before(r.LastActivityAt.Add(time.Duration(p.IdleTimeoutSeconds) * time.Second)) {
				continue
			}
			_, err := c.Pause(ctx, doc.SessionID, doc.OwnerID, r.WorkspaceGeneration, provider, now)
			if err != nil && !errors.Is(err, ErrConflict) && !errors.Is(err, ErrUnready) {
				return err
			}
		}
		if len(rows) < 100 {
			return nil
		}
		after = rows[len(rows)-1].SessionID
	}
}
