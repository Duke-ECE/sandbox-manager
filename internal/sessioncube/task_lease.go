package sessioncube

import (
	"crypto/subtle"
	"time"
)

// TaskLease spans the entire turn, not just a command. Persist changes with the
// workspace CAS before admitting execution. Expiry is uncertainty, never proof
// that remote work stopped. Tokens are internal and must not enter UI projections.
type TaskLease struct {
	SessionID string    `json:"session_id,omitempty"`
	TaskID    string    `json:"task_id"`
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
	Ended     bool      `json:"ended"`
}

func (l TaskLease) belongsTo(session, storageKey string) bool {
	if l.SessionID == "" {
		return session == storageKey
	}
	return l.SessionID == session
}

func BeginTaskLease(task, token string, now time.Time, ttl time.Duration) (TaskLease, error) {
	if !validID(task) || !validID(token) || now.IsZero() || ttl <= 0 || ttl > time.Hour {
		return TaskLease{}, ErrInvalid
	}
	return TaskLease{TaskID: task, Token: token, ExpiresAt: now.Add(ttl)}, nil
}
func (l TaskLease) matches(task, token string) bool {
	return task != "" && token != "" && task == l.TaskID && subtle.ConstantTimeCompare([]byte(token), []byte(l.Token)) == 1
}
func (l TaskLease) Authorize(task, token string, now time.Time) error {
	if !l.matches(task, token) || l.Ended || now.IsZero() || !now.Before(l.ExpiresAt) {
		return ErrUnready
	}
	return nil
}
func (l *TaskLease) Renew(task, token string, now time.Time, ttl time.Duration) error {
	if err := l.Authorize(task, token, now); err != nil {
		return err
	}
	if ttl <= 0 || ttl > time.Hour {
		return ErrInvalid
	}
	l.ExpiresAt = now.Add(ttl)
	return nil
}
func (l *TaskLease) End(task, token string) error {
	if !l.matches(task, token) {
		return ErrUnready
	}
	l.Ended = true
	return nil
}
