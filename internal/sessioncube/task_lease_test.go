package sessioncube

import (
	"testing"
	"time"
)

func TestTaskLeaseCoversModelWaitAndRejectsExpiredRenewal(t *testing.T) {
	now := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	lease, err := BeginTaskLease("turn-1", "token-1", now, 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := lease.Authorize("turn-1", "token-1", now.Add(59*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := lease.Renew("turn-1", "token-1", now.Add(60*time.Second), 60*time.Second); err == nil {
		t.Fatal("expired task revived")
	}
	if err := lease.Authorize("turn-1", "wrong", now); err == nil {
		t.Fatal("wrong capability accepted")
	}
	if err := lease.Renew("turn-1", "token-1", now.Add(30*time.Second), 60*time.Second); err != nil {
		t.Fatal(err)
	}
	if !lease.ExpiresAt.Equal(now.Add(90 * time.Second)) {
		t.Fatal("heartbeat did not extend task")
	}
	if err := lease.End("turn-1", "token-1"); err != nil {
		t.Fatal(err)
	}
	if err := lease.Authorize("turn-1", "token-1", now.Add(31*time.Second)); err == nil {
		t.Fatal("completed task admitted tools")
	}
	if err := lease.End("turn-1", "token-1"); err != nil {
		t.Fatal("completion retry must be idempotent")
	}
}

func TestTaskLeaseBounds(t *testing.T) {
	for _, ttl := range []time.Duration{0, -time.Second, time.Hour + time.Second} {
		if _, err := BeginTaskLease("turn", "token", time.Now(), ttl); err == nil {
			t.Fatal("unbounded lease accepted")
		}
	}
	if _, err := BeginTaskLease("", "token", time.Now(), time.Minute); err == nil {
		t.Fatal("empty task accepted")
	}
}
