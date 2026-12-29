package grpc

import (
	"context"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func (h *LifecycleHandler) ListWorkspaces(ctx context.Context, req *v3.ListWorkspacesRequest) (*v3.ListWorkspacesResponse, error) {
	if err := h.authorizePolicy(ctx); err != nil {
		return nil, err
	}
	if req.GetActorId() == "" {
		return nil, toStatus(sessioncube.ErrInvalid)
	}
	size := int(req.GetPageSize())
	if size == 0 {
		size = 50
	}
	rows, next, err := h.controller.Inventory(ctx, req.GetPageToken(), size)
	if err != nil {
		return nil, toStatus(err)
	}
	result := &v3.ListWorkspacesResponse{NextPageToken: next}
	for _, row := range rows {
		doc := row.Document
		entry := &v3.WorkspaceInventoryEntry{
			Workspace:    projectWorkspace(doc, nil),
			InstanceId:   doc.State.ProviderID,
			RunStartedAt: timestamp(doc.State.Lifecycle.RunStartedAt),
			PausedAt:     timestamp(doc.State.Lifecycle.PausedAt),
		}
		for _, session := range row.Sessions {
			binding := &v3.WorkspaceSessionBinding{SessionId: session.SessionID, AdmissionClosed: session.Closed}
			if session.EndedAt != nil {
				binding.EndedAt = timestamp(*session.EndedAt)
			}
			entry.Sessions = append(entry.Sessions, binding)
		}
		result.Entries = append(result.Entries, entry)
	}
	return result, nil
}

// The gateway passes the authenticated owner. This is the owner-facing usage
// projection; it must never include another owner's or deployment-wide data.
func (h *LifecycleHandler) ListOwnedSandboxes(ctx context.Context, req *v3.ListOwnedSandboxesRequest) (*v3.ListOwnedSandboxesResponse, error) {
	if err := h.authorizePolicy(ctx); err != nil {
		return nil, err
	}
	if req.GetOwnerId() == "" {
		return nil, toStatus(sessioncube.ErrInvalid)
	}
	size := int(req.GetPageSize())
	if size <= 0 || size > 50 {
		size = 50
	}
	rows, next, err := h.controller.OwnedInventory(ctx, req.GetOwnerId(), req.GetPageToken(), size)
	if err != nil {
		return nil, toStatus(err)
	}
	result := &v3.ListOwnedSandboxesResponse{NextPageToken: next}
	for _, row := range rows {
		entry := &v3.OwnedSandbox{Workspace: projectWorkspace(row.Document, nil)}
		for _, session := range row.Sessions {
			binding := &v3.WorkspaceSessionBinding{SessionId: session.SessionID, AdmissionClosed: session.Closed}
			if session.EndedAt != nil {
				binding.EndedAt = timestamp(*session.EndedAt)
			}
			entry.Sessions = append(entry.Sessions, binding)
		}
		result.Entries = append(result.Entries, entry)
	}
	return result, nil
}
