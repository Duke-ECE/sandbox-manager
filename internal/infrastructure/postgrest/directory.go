package postgrest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func (s *WorkspaceStore) Resolve(ctx context.Context, key sessioncube.WorkspaceKey) (sessioncube.WorkspaceBinding, error) {
	if err := key.Validate(); err != nil {
		return sessioncube.WorkspaceBinding{}, err
	}
	q := scoped(key)
	q.Set("select", "workspace_id,sandbox_workspaces!inner(storage_key)")
	q.Set("limit", "1")
	var rows []struct {
		ID        string `json:"workspace_id"`
		Workspace struct {
			Storage string `json:"storage_key"`
		} `json:"sandbox_workspaces"`
	}
	if err := s.directoryRequest(ctx, http.MethodGet, "sandbox_workspace_bindings", q, nil, &rows); err != nil {
		return sessioncube.WorkspaceBinding{}, err
	}
	if len(rows) == 0 {
		return sessioncube.WorkspaceBinding{}, sessioncube.ErrNotFound
	}
	return checkedBinding([]sessioncube.WorkspaceBinding{{WorkspaceID: rows[0].ID, StorageKey: rows[0].Workspace.Storage}})
}

func (s *WorkspaceStore) Bind(ctx context.Context, key sessioncube.WorkspaceKey, id string, state sessioncube.WorkspaceState) (sessioncube.WorkspaceBinding, error) {
	if err := key.Validate(); err != nil {
		return sessioncube.WorkspaceBinding{}, err
	}
	if err := state.Validate(); err != nil {
		return sessioncube.WorkspaceBinding{}, err
	}
	var selected *string
	if id != "" {
		if !sessioncube.ValidWorkspaceID(id) {
			return sessioncube.WorkspaceBinding{}, sessioncube.ErrInvalid
		}
		selected = &id
	}
	payload := map[string]any{"p_deployment": key.DeploymentID, "p_session": key.SessionID, "p_owner": key.OwnerID, "p_workspace": selected, "p_initial_state": state}
	var rows []sessioncube.WorkspaceBinding
	if err := s.directoryRequest(ctx, http.MethodPost, "rpc/bind_sandbox_workspace", nil, payload, &rows); err != nil {
		return sessioncube.WorkspaceBinding{}, err
	}
	return checkedBinding(rows)
}

func checkedBinding(rows []sessioncube.WorkspaceBinding) (sessioncube.WorkspaceBinding, error) {
	if len(rows) != 1 || !sessioncube.ValidWorkspaceID(rows[0].WorkspaceID) || rows[0].StorageKey == "" {
		return sessioncube.WorkspaceBinding{}, sessioncube.ErrUnready
	}
	return rows[0], nil
}

func (s *WorkspaceStore) ListOwned(ctx context.Context, deployment, owner, after string, limit int) ([]sessioncube.WorkspaceBinding, error) {
	q := url.Values{"deployment_id": {"eq." + deployment}, "owner_id": {"eq." + owner}, "select": {"workspace_id,storage_key"}, "order": {"workspace_id.asc"}, "limit": {strconv.Itoa(limit)}}
	if after != "" {
		q.Set("workspace_id", "gt."+after)
	}
	var rows []sessioncube.WorkspaceBinding
	if err := s.directoryRequest(ctx, http.MethodGet, "sandbox_workspaces", q, nil, &rows); err != nil {
		return nil, err
	}
	if len(rows) > limit {
		return nil, sessioncube.ErrUnready
	}
	return rows, nil
}

func (s *WorkspaceStore) directoryRequest(ctx context.Context, method, path string, q url.Values, body, out any) error {
	endpoint := strings.TrimSuffix(s.endpoint, "sandbox_workspace_states") + path
	if len(q) > 0 {
		endpoint += "?" + q.Encode()
	}
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			return sessioncube.ErrInvalid
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(data))
	if err != nil {
		return sessioncube.ErrInvalid
	}
	req.Header.Set("apikey", s.key)
	req.Header.Set("Authorization", "Bearer "+s.key)
	req.Header.Set("Content-Type", "application/json")
	res, err := s.client.Do(req)
	if err != nil {
		return sessioncube.ErrUnready
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 404:
		// Only the bind RPC deliberately signals a missing workspace with PT404.
		// A missing API route for other methods must fail closed.
		if path == "rpc/bind_sandbox_workspace" {
			return sessioncube.ErrNotFound
		}
	case 409:
		return sessioncube.ErrConflict
	case http.StatusTooManyRequests:
		if path == "rpc/reserve_sandbox_workspace" {
			var problem struct {
				Code string `json:"code"`
			}
			if json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&problem) == nil && problem.Code == "PT429" {
				return sessioncube.ErrCapacity
			}
		}
	}
	if res.StatusCode != http.StatusOK {
		return sessioncube.ErrUnready
	}
	const max = 1 << 20
	payload, err := io.ReadAll(io.LimitReader(res.Body, max+1))
	if err != nil || len(payload) > max || json.Unmarshal(payload, out) != nil {
		return sessioncube.ErrUnready
	}
	return nil
}
