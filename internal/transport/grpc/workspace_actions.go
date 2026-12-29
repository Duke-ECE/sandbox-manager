package grpc

import (
	"context"
	"time"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var workspaceActions = map[v3.WorkspaceAction]sessioncube.WorkspaceAction{
	v3.WorkspaceAction_WORKSPACE_ACTION_END_SESSION: sessioncube.EndWorkspace,
	v3.WorkspaceAction_WORKSPACE_ACTION_PAUSE:       sessioncube.PauseWorkspace,
	v3.WorkspaceAction_WORKSPACE_ACTION_RESUME:      sessioncube.ResumeWorkspace,
	v3.WorkspaceAction_WORKSPACE_ACTION_RELEASE:     sessioncube.ReleaseWorkspace,
}

var operationStates = map[string]v3.WorkspaceOperationState{
	sessioncube.OperationPending:   v3.WorkspaceOperationState_WORKSPACE_OPERATION_STATE_PENDING,
	sessioncube.OperationRunning:   v3.WorkspaceOperationState_WORKSPACE_OPERATION_STATE_RUNNING,
	sessioncube.OperationSucceeded: v3.WorkspaceOperationState_WORKSPACE_OPERATION_STATE_SUCCEEDED,
	sessioncube.OperationFailed:    v3.WorkspaceOperationState_WORKSPACE_OPERATION_STATE_FAILED,
}

func operationView(scope *v3.WorkspaceScope, op sessioncube.WorkspaceOperation) *v3.WorkspaceOperation {
	out := &v3.WorkspaceOperation{
		Scope: scope, OperationId: op.ID, Generation: op.Generation,
		State: operationStates[op.State], CreatedAt: timestamppb.New(op.CreatedAt),
	}
	for action, candidate := range workspaceActions {
		if candidate == op.Action {
			out.Action = action
			break
		}
	}
	if !op.CompletedAt.IsZero() {
		out.CompletedAt = timestamppb.New(op.CompletedAt)
	}
	if op.State == sessioncube.OperationFailed {
		out.ErrorCode = "workspace_operation_failed"
	}
	return out
}

func (h *LifecycleHandler) RequestWorkspaceAction(ctx context.Context, req *v3.RequestWorkspaceActionRequest) (*v3.RequestWorkspaceActionResponse, error) {
	scope := req.GetScope()
	op, err := h.controller.RequestSessionAction(ctx, scope.GetSessionId(), scope.GetOwnerId(), req.GetRequestId(), req.GetExpectedGeneration(), workspaceActions[req.GetAction()], time.Now().UTC())
	if err != nil {
		return nil, toStatus(err)
	}
	return &v3.RequestWorkspaceActionResponse{Operation: operationView(scope, op)}, nil
}

func (h *LifecycleHandler) GetWorkspaceOperation(ctx context.Context, req *v3.GetWorkspaceOperationRequest) (*v3.GetWorkspaceOperationResponse, error) {
	scope := req.GetScope()
	doc, err := h.controller.Status(ctx, scope.GetSessionId(), scope.GetOwnerId())
	if err != nil {
		return nil, toStatus(err)
	}
	op, ok := doc.State.Operations[req.GetOperationId()]
	if !ok {
		return nil, toStatus(sessioncube.ErrNotFound)
	}
	return &v3.GetWorkspaceOperationResponse{Operation: operationView(scope, op)}, nil
}
