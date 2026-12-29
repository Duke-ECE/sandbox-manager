package aliyun

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	e2b "github.com/aliyun-fc/e2b-go-sdk"
)

// Capability probe, not a scheduler acceptance test. Never run automatically in
// CI: one paid sandbox, no independent snapshots, immediate verified cleanup.
func TestAlibabaLivePauseResume(t *testing.T) {
	if os.Getenv("POLYAGENT_ALI_LIFECYCLE_LIVE_TEST") != "1" {
		t.Skip("requires explicit paid lifecycle test authorization")
	}
	c, err := New(Config{APIKey: os.Getenv("POLYAGENT_ALI_SANDBOX"), Region: os.Getenv("ALI_SANDBOX_REGION"), Owner: os.Getenv("ALI_SANDBOX_OWNER")})
	if err != nil {
		t.Fatal("missing or invalid live configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	states := []e2b.SandboxState{e2b.SandboxStateRunning, e2b.SandboxStatePaused}
	page, err := c.sdk.ListSandboxes(ctx, &e2b.SandboxQuery{Metadata: map[string]string{ownerKey: c.owner}, State: states}, 100, "")
	if err != nil {
		t.Fatalf("read-only preflight failed (%T)", err)
	}
	if len(page.Items) != 0 || page.HasNext {
		t.Fatal("owned resources exist; refusing another paid allocation")
	}
	session := fmt.Sprintf("lifecycle-probe-%d", time.Now().UnixNano())
	var id string
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 45*time.Second)
		defer done()
		if id != "" {
			if _, err := c.sdk.KillSandbox(cleanup, id); err != nil {
				t.Errorf("exact-resource cleanup failed (%T); do not retry creation", err)
			}
		}
		// Also account for a create that completed after its response was lost.
		query := &e2b.SandboxQuery{Metadata: map[string]string{ownerKey: c.owner, sessionKey: session}, State: states}
		for attempt := 0; attempt < 5; attempt++ {
			left, err := c.sdk.ListSandboxes(cleanup, query, 100, "")
			if err != nil {
				t.Errorf("cleanup verification failed (%T)", err)
				return
			}
			if left.HasNext {
				t.Error("unexpected extra probe resources; manual inspection required")
				return
			}
			if len(left.Items) == 0 {
				if id != "" {
					_, err := c.sdk.GetSandboxInfo(cleanup, id)
					if !errors.Is(safeError(cleanup, err), sessioncube.ErrNotFound) {
						t.Error("deleted instance still readable or deletion uncertain")
						return
					}
				}
				t.Log("cleanup verified: no running or paused probe instance remains")
				return
			}
			for _, item := range left.Items {
				if item.Metadata[ownerKey] != c.owner || item.Metadata[sessionKey] != session {
					t.Error("cleanup ownership mismatch")
					return
				}
				if _, err := c.sdk.KillSandbox(cleanup, item.SandboxID); err != nil {
					t.Errorf("probe cleanup failed (%T)", err)
					return
				}
			}
			select {
			case <-cleanup.Done():
				t.Error("cleanup timed out")
				return
			case <-time.After(time.Second):
			}
		}
		t.Error("cleanup not confirmed; do not retry creation")
	}()
	sb, err := c.Create(ctx, session, os.Getenv("ALI_SANDBOX_TEMPLATE_ID"), 300*time.Second)
	if err != nil {
		t.Fatalf("create failed (%T)", err)
	}
	id = sb.ID()
	t.Log("created one instance; 300-second kill fallback")
	const marker = "polyagent-pause-resume-marker"
	if err := sb.Write(ctx, "/workspace/lifecycle-probe.txt", []byte(marker)); err != nil {
		t.Fatalf("write failed (%T)", err)
	}
	if _, err := c.sdk.PauseSandbox(ctx, id); err != nil {
		t.Fatalf("pause failed (%T)", err)
	}
	for {
		info, err := c.sdk.GetSandboxInfo(ctx, id)
		if err != nil {
			t.Fatalf("read-only paused status failed (%T)", err)
		}
		if info.State == e2b.SandboxStatePaused {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("pause did not converge")
		case <-time.After(time.Second):
		}
	}
	t.Log("deep pause confirmed through read-only status")
	resumed, err := c.sdk.ConnectSandbox(ctx, id, 120)
	if err != nil {
		t.Fatalf("resume failed (%T)", err)
	}
	if resumed.SandboxID() != id {
		t.Fatal("resume replaced instance identity")
	}
	data, err := resumed.Files.Read(ctx, "/workspace/lifecycle-probe.txt", e2b.WithFileUser("root"))
	if err != nil || string(data) != marker {
		t.Fatalf("resumed file verification failed (%T)", err)
	}
	t.Log("same-instance resume preserved workspace file")
	if err := c.sdk.SetSandboxTimeout(ctx, id, 180); err != nil {
		t.Fatalf("renew failed (%T)", err)
	}
	info, err := c.sdk.GetSandboxInfo(ctx, id)
	if err != nil || info.EndAt.Before(time.Now().Add(150*time.Second)) {
		t.Fatalf("renewal deadline not confirmed (%T)", err)
	}
	t.Log("bounded renewal confirmed through provider deadline")
}
