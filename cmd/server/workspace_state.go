package main

import (
	"context"
	"fmt"
	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/memory"
	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/postgrest"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"os"
)

// Preflight only: no schema writes, cloud requests or runtime activation.
func checkWorkspaceState(ctx context.Context) error {
	var store sessioncube.WorkspaceStore
	switch os.Getenv("SANDBOX_WORKSPACE_STATE_BACKEND") {
	case "memory":
		store = memory.NewWorkspaceStore()
	case "postgrest":
		var err error
		store, err = postgrest.NewWorkspaceStore(os.Getenv("SUPABASE_URL"), os.Getenv("SUPABASE_SERVICE_ROLE_KEY"), nil)
		if err != nil {
			return fmt.Errorf("invalid workspace metadata configuration")
		}
	default:
		return fmt.Errorf("SANDBOX_WORKSPACE_STATE_BACKEND must be memory or postgrest")
	}
	_, err := store.List(ctx, os.Getenv("ALI_SANDBOX_OWNER"), "", 1)
	return err
}
