package aliyun

import (
	"context"
	"errors"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	e2b "github.com/aliyun-fc/e2b-go-sdk"
)

// Require a drained provider account scope before starting this local
// implementation. Existing sleeping resources need explicit reconciliation.
func (c *Client) CheckManagedStartup(ctx context.Context) error {
	page, err := c.sdk.ListSandboxes(ctx, &e2b.SandboxQuery{
		Metadata: map[string]string{ownerKey: c.owner},
		State:    []e2b.SandboxState{e2b.SandboxStateRunning, e2b.SandboxStatePaused},
	}, 1, "")
	if err != nil {
		return safeError(ctx, err)
	}
	if len(page.Items) != 0 || page.HasNext {
		return sessioncube.ErrUnready
	}
	return nil
}

func (c *Client) ListOwnedManaged(ctx context.Context) (map[string]sessioncube.ProviderObservation, error) {
	query := &e2b.SandboxQuery{
		Metadata: map[string]string{ownerKey: c.owner},
		State:    []e2b.SandboxState{e2b.SandboxStateRunning, e2b.SandboxStatePaused},
	}
	result := make(map[string]sessioncube.ProviderObservation)
	recovered := make(map[string]string)
	seen := make(map[string]bool)
	for token := ""; ; {
		page, err := c.sdk.ListSandboxes(ctx, query, 100, token)
		if err != nil {
			return nil, safeError(ctx, err)
		}
		for _, item := range page.Items {
			session := item.Metadata[sessionKey]
			if item.Metadata[ownerKey] != c.owner || !sandboxIDPattern.MatchString(session) ||
				!sandboxIDPattern.MatchString(item.SandboxID) || recovered[item.SandboxID] != "" ||
				(item.State != e2b.SandboxStateRunning && item.State != e2b.SandboxStatePaused) {
				return nil, sessioncube.ErrUnready
			}
			result[item.SandboxID] = sessioncube.ProviderObservation{SessionID: session, State: string(item.State), EndAt: item.EndAt}
			recovered[item.SandboxID] = session
		}
		if !page.HasNext {
			break
		}
		if page.NextToken == "" || seen[page.NextToken] {
			return nil, sessioncube.ErrUnready
		}
		token = page.NextToken
		seen[token] = true
	}
	c.mu.Lock()
	c.recovered = recovered
	c.mu.Unlock()
	return result, nil
}

// Managed operations are separate from the disposable pilot. The lifecycle
// service owns durable admission, operation fences, quota and archive commits.
// Provider metadata is independently checked before any existing-instance write.
func validManagedLease(ttl time.Duration) bool {
	return ttl >= time.Second && ttl <= 300*time.Second && ttl%time.Second == 0
}

func (c *Client) CreateManaged(ctx context.Context, sessionID, template string, ttl time.Duration) (sessioncube.Sandbox, error) {
	if !validManagedLease(ttl) || !sandboxIDPattern.MatchString(sessionID) {
		return nil, sessioncube.ErrInvalid
	}
	return c.create(ctx, sessionID, template, ttl, true)
}

func (c *Client) InspectManaged(ctx context.Context, id, sessionID string) (string, time.Time, error) {
	if !sandboxIDPattern.MatchString(id) || !sandboxIDPattern.MatchString(sessionID) {
		return "", time.Time{}, sessioncube.ErrInvalid
	}
	info, err := c.sdk.GetSandboxInfo(ctx, id)
	if err != nil {
		return "", time.Time{}, safeError(ctx, err)
	}
	if info.SandboxID != id || info.Metadata[ownerKey] != c.owner || info.Metadata[sessionKey] != sessionID {
		return "", time.Time{}, sessioncube.ErrUnready
	}
	return string(info.State), info.EndAt, nil
}

func (c *Client) PauseManaged(ctx context.Context, id, sessionID string) error {
	state, _, err := c.InspectManaged(ctx, id, sessionID)
	if err != nil {
		return err
	}
	if state == "paused" {
		return nil
	}
	if state != "running" {
		return sessioncube.ErrUnready
	}
	if _, err := c.sdk.PauseSandbox(ctx, id); err != nil {
		return safeError(ctx, err)
	}
	return c.waitManagedState(ctx, id, sessionID, "paused")
}

func (c *Client) waitManagedState(ctx context.Context, id, sessionID, wanted string) error {
	check, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		state, _, err := c.InspectManaged(check, id, sessionID)
		if err != nil {
			return err
		}
		if state == wanted {
			return nil
		}
		select {
		case <-check.Done():
			return check.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (c *Client) ResumeManaged(ctx context.Context, id, sessionID string, ttl time.Duration) (sessioncube.Sandbox, error) {
	if !validManagedLease(ttl) {
		return nil, sessioncube.ErrInvalid
	}
	state, _, err := c.InspectManaged(ctx, id, sessionID)
	if err != nil {
		return nil, err
	}
	if state != "running" && state != "paused" {
		return nil, sessioncube.ErrUnready
	}
	// Explicitly authorized resume/attach, unlike a status poll. Connect can
	// renew running instances; caller must reserve this finite run budget first.
	sb, err := c.sdk.ConnectSandbox(ctx, id, int(ttl/time.Second))
	if err != nil {
		return nil, safeError(ctx, err)
	}
	if sb.SandboxID() != id {
		return nil, sessioncube.ErrUnready
	}
	if err := c.waitManagedState(ctx, id, sessionID, "running"); err != nil {
		return nil, err
	}
	result := &sandbox{sdk: sb, client: c, persistent: true}
	c.mu.Lock()
	c.active[id] = result
	c.mu.Unlock()
	return result, nil
}

func (c *Client) RenewManaged(ctx context.Context, id, sessionID string, ttl time.Duration) error {
	if !validManagedLease(ttl) {
		return sessioncube.ErrInvalid
	}
	state, _, err := c.InspectManaged(ctx, id, sessionID)
	if err != nil {
		return err
	}
	if state != "running" {
		return sessioncube.ErrUnready
	}
	started := time.Now()
	if err := c.sdk.SetSandboxTimeout(ctx, id, int(ttl/time.Second)); err != nil {
		return safeError(ctx, err)
	}
	state, end, err := c.InspectManaged(ctx, id, sessionID)
	if err != nil {
		return err
	}
	if state != "running" || end.Before(started.Add(ttl-time.Second)) {
		return sessioncube.ErrUnready
	}
	return nil
}

func (c *Client) DestroyManaged(ctx context.Context, id, sessionID string) error {
	_, _, err := c.InspectManaged(ctx, id, sessionID)
	if errors.Is(err, sessioncube.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := c.sdk.KillSandbox(ctx, id); err != nil {
		return safeError(ctx, err)
	}
	check, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		_, _, err = c.InspectManaged(check, id, sessionID)
		if errors.Is(err, sessioncube.ErrNotFound) {
			break
		}
		if err != nil {
			return err
		}
		select {
		case <-check.Done():
			return check.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	c.mu.Lock()
	delete(c.active, id)
	delete(c.recovered, id)
	c.mu.Unlock()
	return nil
}
