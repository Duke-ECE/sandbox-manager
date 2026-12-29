package grpc

import (
	"context"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
)

func (h *LifecycleHandler) BindSessionWorkspace(ctx context.Context, req *v3.BindSessionWorkspaceRequest) (*v3.BindSessionWorkspaceResponse, error) {
	if err := h.authorizePolicy(ctx); err != nil {
		return nil, err
	}
	scope := req.GetScope()
	binding, err := h.controller.BindSession(ctx, scope.GetSessionId(), scope.GetOwnerId(), req.GetWorkspaceId())
	if err != nil {
		return nil, toStatus(err)
	}
	return &v3.BindSessionWorkspaceResponse{WorkspaceId: binding.WorkspaceID}, nil
}

func (h *LifecycleHandler) ListOwnedWorkspaces(ctx context.Context, req *v3.ListOwnedWorkspacesRequest) (*v3.ListOwnedWorkspacesResponse, error) {
	if err := h.authorizePolicy(ctx); err != nil {
		return nil, err
	}
	size := int(req.GetPageSize())
	if size <= 0 || size > 50 {
		size = 50
	}
	rows, err := h.controller.ListOwned(ctx, req.GetOwnerId(), req.GetPageToken(), size+1)
	if err != nil {
		return nil, toStatus(err)
	}
	resp := &v3.ListOwnedWorkspacesResponse{}
	if len(rows) > size {
		rows = rows[:size]
		resp.NextPageToken = rows[len(rows)-1].WorkspaceID
	}
	for _, row := range rows {
		title := "Workspace"
		if len(row.WorkspaceID) >= 8 {
			title += " " + row.WorkspaceID[:8]
		}
		if len(row.StorageKey) > 5 && row.StorageKey[:5] == "sess-" {
			title = "Chat " + row.StorageKey
		}
		resp.Workspaces = append(resp.Workspaces, &v3.OwnedWorkspace{WorkspaceId: row.WorkspaceID, Title: title})
	}
	return resp, nil
}
