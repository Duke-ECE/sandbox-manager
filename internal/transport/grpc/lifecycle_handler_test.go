package grpc

import (
	"context"
	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/memory"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"strings"
	"testing"
	"time"
)

func TestWorkspacePolicyRequiresSeparateAdministrativeToken(t *testing.T) {
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	h := NewLifecycleHandler(controller)
	h.SetPolicyToken("policy-test")
	req := &v3.GetWorkspacePolicyRequest{ActorId: "admin"}
	if _, err := h.GetWorkspacePolicy(context.Background(), req); status.Code(err) != codes.PermissionDenied {
		t.Fatal("runtime could access policy", err)
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-workspace-policy-token", "policy-test"))
	result, err := h.GetWorkspacePolicy(ctx, req)
	if err != nil || result.GetCurrent().GetPolicy().GetIdleTimeoutSeconds() != 60 {
		t.Fatalf("policy unavailable: %v", err)
	}
}

func TestCapacityPolicyDistinguishesOmittedValueFromUnlimited(t *testing.T) {
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	handler := NewLifecycleHandler(controller)
	handler.SetPolicyToken("policy-test")
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-workspace-policy-token", "policy-test"))
	current, err := handler.GetWorkspacePolicy(ctx, &v3.GetWorkspacePolicyRequest{ActorId: "admin"})
	if err != nil {
		t.Fatal(err)
	}
	policy := current.GetCurrent().GetPolicy()
	if policy.MaxAllocatedInstances == nil || policy.GetMaxAllocatedInstances() != 0 {
		t.Fatal("default unlimited value must be explicit on the wire")
	}
	req := &v3.UpdateWorkspacePolicyRequest{ActorId: "admin", RequestId: "limit", ExpectedRevision: 1, Policy: policy}
	one, zero := int64(1), int64(0)
	policy.MaxAllocatedInstances = &one
	if _, err := handler.UpdateWorkspacePolicy(ctx, req); err != nil {
		t.Fatal(err)
	}
	req.RequestId, req.ExpectedRevision, policy.MaxAllocatedInstances = "old-client", 2, nil
	result, err := handler.UpdateWorkspacePolicy(ctx, req)
	if err != nil || result.GetRevision().GetPolicy().GetMaxAllocatedInstances() != 1 {
		t.Fatalf("omitted field should preserve the configured limit: %v", err)
	}
	req.RequestId, req.ExpectedRevision, policy.MaxAllocatedInstances = "unlimited", 3, &zero
	result, err = handler.UpdateWorkspacePolicy(ctx, req)
	if err != nil || result.GetRevision().GetPolicy().GetMaxAllocatedInstances() != 0 {
		t.Fatalf("explicit zero should clear the limit: %v", err)
	}
}

type lifecycleToolProvider struct{ sessioncube.ManagedProvider }
type lifecycleToolSandbox struct{ sessioncube.Sandbox }

func (lifecycleToolProvider) CreateManaged(context.Context, string, string, time.Duration) (sessioncube.Sandbox, error) {
	return lifecycleToolSandbox{}, nil
}
func (lifecycleToolSandbox) ID() string { return "test-instance" }
func (lifecycleToolSandbox) Run(_ context.Context, command string, _ time.Duration) (sessioncube.CommandResult, error) {
	return sessioncube.CommandResult{Stdout: command}, nil
}

func TestLifecycleExecutesToolUsingTaskLease(t *testing.T) {
	ctx := context.Background()
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	h := NewManagedLifecycleHandler(controller, lifecycleToolProvider{}, nil, "base")
	scope := &v3.WorkspaceScope{SessionId: "session", OwnerId: "owner"}
	begun, err := h.BeginWorkspaceTask(ctx, &v3.BeginWorkspaceTaskRequest{Scope: scope, TaskId: "turn"})
	if err != nil {
		t.Fatal(err)
	}
	req := &v3.ExecuteWorkspaceToolRequest{Scope: scope, TaskId: "turn", LeaseToken: begun.LeaseToken, Tool: &v3.ExecuteWorkspaceToolRequest_Bash{Bash: &v3.BashTool{Command: "pwd"}}}
	result, err := h.ExecuteWorkspaceTool(ctx, req)
	if err != nil || result.GetStdout() != "pwd" {
		t.Fatalf("tool was not executed: %v", err)
	}
}

func TestManagedServerDoesNotRegisterLegacyToolService(t *testing.T) {
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	server, err := NewWorkspaceServer(NewLifecycleHandler(controller), "test-token")
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	services := server.GetServiceInfo()
	if _, exists := services["sandbox.v3.SessionSandboxService"]; exists {
		t.Fatal("legacy service bypasses workspace task lease")
	}
	if _, exists := services["sandbox.v3.WorkspaceLifecycleService"]; !exists {
		t.Fatal("workspace service missing")
	}
}

func TestWorkspaceActionCanBePolled(t *testing.T) {
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	h := NewLifecycleHandler(controller)
	ctx := context.Background()
	scope := &v3.WorkspaceScope{SessionId: "session", OwnerId: "owner"}
	begun, err := h.BeginWorkspaceTask(ctx, &v3.BeginWorkspaceTaskRequest{Scope: scope, TaskId: "turn"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.EndWorkspaceTask(ctx, &v3.EndWorkspaceTaskRequest{Scope: scope, TaskId: "turn", LeaseToken: begun.GetLeaseToken()}); err != nil {
		t.Fatal(err)
	}
	requested, err := h.RequestWorkspaceAction(ctx, &v3.RequestWorkspaceActionRequest{Scope: scope, RequestId: "req", ExpectedGeneration: 1, Action: v3.WorkspaceAction_WORKSPACE_ACTION_RELEASE})
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.GetWorkspaceOperation(ctx, &v3.GetWorkspaceOperationRequest{Scope: scope, OperationId: requested.GetOperation().GetOperationId()})
	if err != nil || got.GetOperation().GetState() != v3.WorkspaceOperationState_WORKSPACE_OPERATION_STATE_PENDING {
		t.Fatalf("pending task not visible: %v", err)
	}
}

func TestLifecycleTaskHandlers(t *testing.T) {
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	h := NewLifecycleHandler(controller)
	ctx := context.Background()
	scope := &v3.WorkspaceScope{SessionId: "session", OwnerId: "owner"}
	begun, err := h.BeginWorkspaceTask(ctx, &v3.BeginWorkspaceTaskRequest{Scope: scope, TaskId: "turn"})
	if err != nil || begun.GetLeaseToken() == "" {
		t.Fatalf("begin failed: %v", err)
	}
	if begun.GetHeartbeatSeconds() != 15 {
		t.Fatal("missing heartbeat interval")
	}
	if _, err := h.RenewWorkspaceTask(ctx, &v3.RenewWorkspaceTaskRequest{Scope: scope, TaskId: "turn", LeaseToken: "wrong"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("invalid lease accepted", err)
	}
	if _, err := h.EndWorkspaceTask(ctx, &v3.EndWorkspaceTaskRequest{Scope: scope, TaskId: "turn", LeaseToken: begun.LeaseToken}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.BeginWorkspaceTask(ctx, &v3.BeginWorkspaceTaskRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatal("missing scope accepted", err)
	}
}

func TestGetWorkspaceDoesNotExposeTaskCapability(t *testing.T) {
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	h := NewLifecycleHandler(controller)
	ctx := context.Background()
	scope := &v3.WorkspaceScope{SessionId: "session", OwnerId: "owner"}
	before, err := h.GetWorkspace(ctx, &v3.GetWorkspaceRequest{Scope: scope})
	if err != nil || before.GetWorkspace().GetPhase() != v3.WorkspacePhase_WORKSPACE_PHASE_ABSENT {
		t.Fatalf("new workspace status: %v", err)
	}
	begun, err := h.BeginWorkspaceTask(ctx, &v3.BeginWorkspaceTaskRequest{Scope: scope, TaskId: "turn"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := h.GetWorkspace(ctx, &v3.GetWorkspaceRequest{Scope: scope})
	if err != nil || result.GetWorkspace().GetActiveTasks() != 1 || strings.Contains(result.String(), begun.LeaseToken) {
		t.Fatalf("unsafe or inaccurate status: %v", err)
	}
}
