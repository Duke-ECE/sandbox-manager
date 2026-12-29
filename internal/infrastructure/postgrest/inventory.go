package postgrest

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func (s *WorkspaceStore) InventoryBindings(ctx context.Context, deployment string, keys []string) ([]sessioncube.InventoryBinding, error) {
	if len(keys) == 0 || len(keys) > 50 {
		return nil, sessioncube.ErrInvalid
	}
	for _, key := range keys {
		if err := sessioncube.ValidateWorkspacePage(deployment, key, 1); err != nil {
			return nil, err
		}
	}
	q := url.Values{
		"deployment_id":                    {"eq." + deployment},
		"storage_key":                      {"in.(" + strings.Join(keys, ",") + ")"},
		"select":                           {"workspace_id,storage_key,sandbox_workspace_bindings(session_id,ended_at)"},
		"sandbox_workspace_bindings.order": {"session_id.asc"},
	}
	var rows []sessioncube.InventoryBinding
	if err := s.directoryRequest(ctx, http.MethodGet, "sandbox_workspaces", q, nil, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}
