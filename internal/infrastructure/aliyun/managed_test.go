package aliyun

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

type managedProvider interface {
	CreateManaged(context.Context, string, string, time.Duration) (sessioncube.Sandbox, error)
	InspectManaged(context.Context, string, string) (string, time.Time, error)
	PauseManaged(context.Context, string, string) error
	ResumeManaged(context.Context, string, string, time.Duration) (sessioncube.Sandbox, error)
	RenewManaged(context.Context, string, string, time.Duration) error
	DestroyManaged(context.Context, string, string) error
}

func managed(t *testing.T, c *Client) managedProvider {
	t.Helper()
	p, ok := any(c).(managedProvider)
	if !ok {
		t.Fatal("Alibaba adapter does not implement managed lifecycle")
	}
	return p
}

func TestManagedPauseAndResumeVerifyOwnership(t *testing.T) {
	state, owner := "running", "test-deploy"
	mutations := 0
	c := fixture(t, func(r *http.Request) (*http.Response, error) {
		if r.Method == "GET" {
			return reply(200, `{"sandboxID":"sb-1","state":"`+state+`","metadata":{"polyagent_owner":"`+owner+`","managed_agents_session_id":"s"}}`), nil
		}
		mutations++
		switch r.URL.Path {
		case "/sandboxes/sb-1/pause":
			state = "paused"
			return reply(204, ""), nil
		case "/sandboxes/sb-1/connect":
			state = "running"
			return reply(200, `{"sandboxID":"sb-1","envdVersion":"0.6.4"}`), nil
		default:
			t.Error("unexpected mutation", r.URL.Path)
			return reply(500, ""), nil
		}
	})
	p, ctx := managed(t, c), context.Background()
	if state, _, err := p.InspectManaged(ctx, "sb-1", "s"); err != nil || state != "running" || mutations != 0 {
		t.Fatalf("read-only inspect: %s %v mutations=%d", state, err, mutations)
	}
	if err := p.PauseManaged(ctx, "sb-1", "s"); err != nil || state != "paused" {
		t.Fatalf("pause: %v", err)
	}
	sb, err := p.ResumeManaged(ctx, "sb-1", "s", 120*time.Second)
	if err != nil || sb.ID() != "sb-1" || mutations != 2 {
		t.Fatalf("resume: %v mutations=%d", err, mutations)
	}
	owner = "other"
	for _, mutate := range []func() error{
		func() error { return p.PauseManaged(ctx, "sb-1", "s") },
		func() error { _, err := p.ResumeManaged(ctx, "sb-1", "s", time.Minute); return err },
		func() error { return p.RenewManaged(ctx, "sb-1", "s", time.Minute) },
		func() error { return p.DestroyManaged(ctx, "sb-1", "s") },
	} {
		if err := mutate(); err == nil {
			t.Error("foreign instance accepted")
		}
	}
	if mutations != 2 {
		t.Fatal("foreign instance was mutated")
	}
}

func TestManagedCreatePausesOnExpiryAndDoesNotDestroyOnCommandFailure(t *testing.T) {
	deleted := false
	c := fixture(t, func(r *http.Request) (*http.Response, error) {
		switch r.Method + " " + r.URL.Path {
		case "POST /sandboxes":
			var body struct {
				AutoPause  bool `json:"autoPause"`
				AutoResume struct {
					Enabled bool `json:"enabled"`
				} `json:"autoResume"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if !body.AutoPause || body.AutoResume.Enabled {
				t.Error("managed expiry must pause without incidental auto-resume")
			}
			return reply(201, `{"sandboxID":"sb-1","envdVersion":"0.6.4"}`), nil
		case "POST /filesystem.Filesystem/MakeDir":
			return reply(200, `{}`), nil
		case "DELETE /sandboxes/sb-1":
			deleted = true
			return reply(204, ""), nil
		default:
			return nil, errors.New("uncertain command outcome")
		}
	})
	p := managed(t, c)
	sb, err := p.CreateManaged(context.Background(), "s", "base", 300*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sb.Run(context.Background(), "echo hi", time.Second); err == nil {
		t.Error("missing uncertain execution error")
	}
	if deleted {
		t.Fatal("unsaved persistent workspace destroyed on command failure")
	}
}

func TestManagedRejectsUnboundedLeaseWithoutCloudCalls(t *testing.T) {
	c := fixture(t, func(*http.Request) (*http.Response, error) {
		t.Error("unexpected cloud call")
		return reply(500, ""), nil
	})
	p, ctx := managed(t, c), context.Background()
	for _, ttl := range []time.Duration{0, -1, 301 * time.Second, time.Second + 1} {
		if _, err := p.CreateManaged(ctx, "s", "base", ttl); !errors.Is(err, sessioncube.ErrInvalid) {
			t.Error("invalid create lease accepted", ttl)
		}
		if _, err := p.ResumeManaged(ctx, "sb-1", "s", ttl); !errors.Is(err, sessioncube.ErrInvalid) {
			t.Error("invalid resume lease accepted", ttl)
		}
		if err := p.RenewManaged(ctx, "sb-1", "s", ttl); !errors.Is(err, sessioncube.ErrInvalid) {
			t.Error("invalid renewal accepted", ttl)
		}
	}
}

func TestManagedCreateUsesDurableGuardInsteadOfPilotLatch(t *testing.T) {
	requests := 0
	client := fixture(t, func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodPost || r.URL.Path != "/sandboxes" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		requests++
		return reply(400, `{"message":"provider rejected create"}`), nil
	})
	provider := managed(t, client)
	for range 2 {
		if _, err := provider.CreateManaged(context.Background(), "s", "base", time.Minute); err == nil || errors.Is(err, sessioncube.ErrLimit) {
			t.Fatalf("expected provider error, got %v", err)
		}
	}
	if requests != 2 {
		t.Fatalf("expected two independently admitted attempts, got %d provider requests", requests)
	}
}

func TestManagedDestroyWaitsForConfirmedAbsence(t *testing.T) {
	reads, deletes := 0, 0
	c := fixture(t, func(r *http.Request) (*http.Response, error) {
		if r.Method == "DELETE" {
			deletes++
			return reply(204, ""), nil
		}
		reads++
		if reads >= 3 {
			return reply(404, `{"message":"not found"}`), nil
		}
		return reply(200, `{"sandboxID":"sb-1","state":"running","metadata":{"polyagent_owner":"test-deploy","managed_agents_session_id":"s"}}`), nil
	})
	if err := managed(t, c).DestroyManaged(context.Background(), "sb-1", "s"); err != nil {
		t.Fatalf("eventually confirmed deletion should succeed: %v", err)
	}
	if deletes != 1 || reads < 3 {
		t.Fatalf("must poll without repeating deletion: deletes=%d reads=%d", deletes, reads)
	}
}
