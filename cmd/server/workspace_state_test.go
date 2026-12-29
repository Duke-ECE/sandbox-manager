package main

import (
	"context"
	"testing"
)

func TestWorkspaceStatePreflightUsesMemoryWithoutCloud(t *testing.T) {
	t.Setenv("SANDBOX_WORKSPACE_STATE_BACKEND", "memory")
	t.Setenv("ALI_SANDBOX_OWNER", "dev")
	t.Setenv("SUPABASE_URL", "")
	t.Setenv("SUPABASE_SERVICE_ROLE_KEY", "")
	if err := checkWorkspaceState(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceStatePreflightFailsClosed(t *testing.T) {
	for _, backend := range []string{"", "unexpected", "postgrest"} {
		t.Run(backend, func(t *testing.T) {
			t.Setenv("SANDBOX_WORKSPACE_STATE_BACKEND", backend)
			t.Setenv("ALI_SANDBOX_OWNER", "dev")
			t.Setenv("SUPABASE_URL", "")
			t.Setenv("SUPABASE_SERVICE_ROLE_KEY", "")
			if err := checkWorkspaceState(context.Background()); err == nil {
				t.Fatal("invalid preflight configuration accepted")
			}
		})
	}
}
