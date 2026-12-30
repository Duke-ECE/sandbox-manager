package grpc

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type LifecycleHandler struct {
	v3.UnimplementedWorkspaceLifecycleServiceServer
	controller  *sessioncube.Controller
	provider    sessioncube.ManagedProvider
	archives    sessioncube.ArchiveReader
	template    string
	policyToken string
}

func NewManagedLifecycleHandler(controller *sessioncube.Controller, provider sessioncube.ManagedProvider, archives sessioncube.ArchiveReader, template string) *LifecycleHandler {
	return &LifecycleHandler{controller: controller, provider: provider, archives: archives, template: template}
}

func (h *LifecycleHandler) ExecuteWorkspaceTool(ctx context.Context, req *v3.ExecuteWorkspaceToolRequest) (*v3.ExecuteWorkspaceToolResponse, error) {
	readOnlyTool := false
	switch req.GetTool().(type) {
	case *v3.ExecuteWorkspaceToolRequest_Read:
		readOnlyTool = true
	}
	if err := checkToolPermission(req.GetPermissionMode(), readOnlyTool); err != nil {
		return nil, toStatus(err)
	}
	scope := req.GetScope()
	legacy := &v3.ExecuteToolRequest{SessionId: scope.GetSessionId(), TimeoutSeconds: req.GetTimeoutSeconds()}
	readOnly := false
	switch tool := req.GetTool().(type) {
	case *v3.ExecuteWorkspaceToolRequest_Bash:
		if tool.Bash == nil || strings.TrimSpace(tool.Bash.GetCommand()) == "" {
			return nil, toStatus(sessioncube.ErrInvalid)
		}
		legacy.Tool = &v3.ExecuteToolRequest_Bash{Bash: tool.Bash}
	case *v3.ExecuteWorkspaceToolRequest_Read:
		readOnly = true
		legacy.Tool = &v3.ExecuteToolRequest_Read{Read: tool.Read}
	case *v3.ExecuteWorkspaceToolRequest_Write:
		legacy.Tool = &v3.ExecuteToolRequest_Write{Write: tool.Write}
	case *v3.ExecuteWorkspaceToolRequest_Edit:
		legacy.Tool = &v3.ExecuteToolRequest_Edit{Edit: tool.Edit}
	default:
		return nil, toStatus(sessioncube.ErrInvalid)
	}
	var result *v3.ExecuteToolResponse
	exec := h.controller.Execute
	if readOnly {
		exec = h.controller.ExecuteRead
	}
	err := exec(ctx, scope.GetSessionId(), scope.GetOwnerId(), req.GetTaskId(), req.GetLeaseToken(), h.provider, h.archives, h.template, time.Now().UTC(), func(sb sessioncube.Sandbox) error {
		var err error
		result, err = NewSessionHandler(sessioncube.BoundTools(scope.GetSessionId(), sb)).ExecuteTool(ctx, legacy)
		return err
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, toStatus(err)
	}
	return &v3.ExecuteWorkspaceToolResponse{ExitCode: result.ExitCode, Stdout: result.Stdout, Stderr: result.Stderr, Truncated: result.Truncated}, nil
}

func NewLifecycleHandler(controller *sessioncube.Controller) *LifecycleHandler {
	return &LifecycleHandler{controller: controller}
}

func (h *LifecycleHandler) GetWorkspace(ctx context.Context, req *v3.GetWorkspaceRequest) (*v3.GetWorkspaceResponse, error) {
	scope := req.GetScope()
	doc, err := h.controller.Status(ctx, scope.GetSessionId(), scope.GetOwnerId())
	view := &v3.WorkspaceView{Scope: scope, Phase: v3.WorkspacePhase_WORKSPACE_PHASE_ABSENT}
	switch {
	case errors.Is(err, sessioncube.ErrNotFound):
		return &v3.GetWorkspaceResponse{Workspace: view}, nil
	case err != nil:
		return nil, toStatus(err)
	}
	return &v3.GetWorkspaceResponse{Workspace: projectWorkspace(doc, scope)}, nil
}

func projectWorkspace(doc sessioncube.WorkspaceDocument, scope *v3.WorkspaceScope) *v3.WorkspaceView {
	state, record := doc.State, doc.State.Lifecycle
	view := &v3.WorkspaceView{Scope: scope, Phase: v3.WorkspacePhase_WORKSPACE_PHASE_ABSENT}
	view.Generation = record.WorkspaceGeneration
	view.WorkspaceId = doc.WorkspaceID
	view.ActiveTasks = int64(record.ActiveTasks)
	view.AdmissionClosed = state.AdmissionClosed
	view.OperationId = state.PendingOperation
	view.PolicyRevision, _ = strconv.ParseInt(record.PolicyRevision, 10, 64)
	view.SaveState = v3.WorkspaceSaveState_WORKSPACE_SAVE_STATE_NEVER_SAVED
	view.LastActivityAt = timestamp(record.LastActivityAt)
	if state.ProviderID != "" {
		view.LeaseDeadline = timestamp(record.LeaseExpiresAt)
	}
	if record.Phase == sessioncube.PhaseRunning && record.ActiveTasks == 0 &&
		state.Policy.IdlePauseEnabled && !record.LastActivityAt.IsZero() {
		view.IdleDeadline = timestamp(record.LastActivityAt.Add(time.Duration(state.Policy.IdleTimeoutSeconds) * time.Second))
	}
	if record.Phase == sessioncube.PhaseSleeping && !record.PausedAt.IsZero() {
		deadline := record.PausedAt.Add(time.Duration(state.Policy.SleepRetentionSeconds) * time.Second)
		view.SleepDeadline = timestamp(deadline)
	}
	if state.Archive != nil {
		view.LastSavedAt = timestamppb.New(state.Archive.CommittedAt)
		view.SaveState = v3.WorkspaceSaveState_WORKSPACE_SAVE_STATE_DIRTY_OR_UNKNOWN
	}
	switch record.Phase {
	case sessioncube.PhaseRunning:
		view.Phase = v3.WorkspacePhase_WORKSPACE_PHASE_READY
		if record.ActiveTasks > 0 {
			view.Phase = v3.WorkspacePhase_WORKSPACE_PHASE_BUSY
		}
	case sessioncube.PhaseSleeping:
		view.Phase = v3.WorkspacePhase_WORKSPACE_PHASE_SLEEPING
	case sessioncube.PhaseArchiving:
		view.Phase = v3.WorkspacePhase_WORKSPACE_PHASE_ARCHIVING
		view.SaveState = v3.WorkspaceSaveState_WORKSPACE_SAVE_STATE_SAVING
	case sessioncube.PhaseReleased:
		if state.AllocationID != "" && record.OperationInFlight {
			view.Phase = v3.WorkspacePhase_WORKSPACE_PHASE_UNKNOWN
			if record.ActiveTasks > 0 {
				view.Phase = v3.WorkspacePhase_WORKSPACE_PHASE_PROVISIONING
			}
		} else if state.Archive != nil {
			view.Phase = v3.WorkspacePhase_WORKSPACE_PHASE_RELEASED
			view.SaveState = v3.WorkspaceSaveState_WORKSPACE_SAVE_STATE_SAVED
		}
	default:
		view.Phase = v3.WorkspacePhase_WORKSPACE_PHASE_UNKNOWN
	}
	return view
}

func timestamp(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}
func (h *LifecycleHandler) BeginWorkspaceTask(ctx context.Context, req *v3.BeginWorkspaceTaskRequest) (*v3.BeginWorkspaceTaskResponse, error) {
	scope := req.GetScope()
	doc, err := h.controller.Begin(ctx, scope.GetSessionId(), scope.GetOwnerId(), req.GetTaskId(), time.Now().UTC())
	if err != nil {
		return nil, toStatus(err)
	}
	return &v3.BeginWorkspaceTaskResponse{LeaseToken: doc.State.Task.Token, ExpiresAt: timestamppb.New(doc.State.Task.ExpiresAt), HeartbeatSeconds: 15}, nil
}
func (h *LifecycleHandler) RenewWorkspaceTask(ctx context.Context, req *v3.RenewWorkspaceTaskRequest) (*v3.RenewWorkspaceTaskResponse, error) {
	scope := req.GetScope()
	doc, err := h.controller.Renew(ctx, scope.GetSessionId(), scope.GetOwnerId(), req.GetTaskId(), req.GetLeaseToken(), time.Now().UTC())
	if err != nil {
		return nil, toStatus(err)
	}
	return &v3.RenewWorkspaceTaskResponse{ExpiresAt: timestamppb.New(doc.State.Task.ExpiresAt)}, nil
}
func (h *LifecycleHandler) EndWorkspaceTask(ctx context.Context, req *v3.EndWorkspaceTaskRequest) (*v3.EndWorkspaceTaskResponse, error) {
	scope := req.GetScope()
	_, err := h.controller.End(ctx, scope.GetSessionId(), scope.GetOwnerId(), req.GetTaskId(), req.GetLeaseToken(), time.Now().UTC())
	if err != nil {
		return nil, toStatus(err)
	}
	return &v3.EndWorkspaceTaskResponse{}, nil
}
