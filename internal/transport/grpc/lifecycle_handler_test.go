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

func TestWorkspacePolicyRequiresPrivilegedCallerToken(t *testing.T) {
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

func TestOwnerPolicyCannotChangeDeploymentLimits(t *testing.T) {
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	handler := NewLifecycleHandler(controller)
	handler.SetPolicyToken("policy-test")
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-workspace-policy-token", "policy-test"))
	deployment, err := controller.CurrentPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	one, zero := int64(1), int64(0)
	deployment.Policy.MaxAllocatedInstances = one
	if _, err := controller.UpdatePolicy(ctx, "deploy", "limit", deployment.Revision, deployment.Policy, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	alice, err := handler.GetWorkspacePolicy(ctx, &v3.GetWorkspacePolicyRequest{ActorId: "alice"})
	if err != nil || alice.GetCurrent().GetPolicy().GetMaxAllocatedInstances() != 1 {
		t.Fatalf("owner did not inherit deployment limit: %v", err)
	}
	update := alice.GetCurrent().GetPolicy()
	update.IdleTimeoutSeconds = 45
	update.MaxAllocatedInstances = &zero
	next, err := handler.UpdateWorkspacePolicy(ctx, &v3.UpdateWorkspacePolicyRequest{
		ActorId: "alice", RequestId: "pref", ExpectedRevision: alice.GetCurrent().GetRevision(), Policy: update,
	})
	if err != nil || next.GetRevision().GetPolicy().GetIdleTimeoutSeconds() != 45 || next.GetRevision().GetPolicy().GetMaxAllocatedInstances() != 1 {
		t.Fatalf("owner policy update failed or changed deployment field: %+v, %v", next, err)
	}
	bob, err := handler.GetWorkspacePolicy(ctx, &v3.GetWorkspacePolicyRequest{ActorId: "bob"})
	if err != nil || bob.GetCurrent().GetPolicy().GetIdleTimeoutSeconds() != 60 {
		t.Fatalf("owner policy leaked: %+v, %v", bob, err)
	}
}

type lifecycleToolProvider struct{ sessioncube.ManagedProvider }
type lifecycleToolSandbox struct{ sessioncube.Sandbox }

func (lifecycleToolProvider) CreateManaged(context.Context, string, string, time.Duration) (sessioncube.Sandbox, error) {
	return lifecycleToolSandbox{}, nil
}
func (lifecycleToolProvider) Connect(context.Context, string) (sessioncube.Sandbox, error) {
	return lifecycleToolSandbox{}, nil
}
func (lifecycleToolSandbox) ID() string { return "test-instance" }
func (lifecycleToolSandbox) Run(_ context.Context, command string, _ time.Duration) (sessioncube.CommandResult, error) {
	return sessioncube.CommandResult{Stdout: command}, nil
}
func (lifecycleToolSandbox) Read(context.Context, string, int) ([]byte, error) {
	return nil, sessioncube.ErrNotFound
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
	readOnlyBash := &v3.ExecuteWorkspaceToolRequest{
		Scope: scope, TaskId: "turn", LeaseToken: begun.LeaseToken, PermissionMode: "read-only",
		Tool: &v3.ExecuteWorkspaceToolRequest_Bash{Bash: &v3.BashTool{Command: "pwd"}},
	}
	if _, err := h.ExecuteWorkspaceTool(ctx, readOnlyBash); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("read-only bash: code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
	}
	readOnlyWrite := &v3.ExecuteWorkspaceToolRequest{
		Scope: scope, TaskId: "turn", LeaseToken: begun.LeaseToken, PermissionMode: "read-only",
		Tool: &v3.ExecuteWorkspaceToolRequest_Write{Write: &v3.WriteTool{Path: "a.txt", Content: "changed"}},
	}
	if _, err := h.ExecuteWorkspaceTool(ctx, readOnlyWrite); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("read-only write: code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
	}
	unknownMode := &v3.ExecuteWorkspaceToolRequest{
		Scope: scope, TaskId: "turn", LeaseToken: begun.LeaseToken, PermissionMode: "full-access",
		Tool: &v3.ExecuteWorkspaceToolRequest_Read{Read: &v3.ReadTool{Path: "a.txt"}},
	}
	if _, err := h.ExecuteWorkspaceTool(ctx, unknownMode); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown permission: code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

func TestLifecycleMissingReadDoesNotFenceTaskLease(t *testing.T) {
	ctx := context.Background()
	controller := sessioncube.NewController(memory.NewWorkspaceStore(), "local", sessioncube.DefaultLifecyclePolicy())
	h := NewManagedLifecycleHandler(controller, lifecycleToolProvider{}, nil, "base")
	scope := &v3.WorkspaceScope{SessionId: "session", OwnerId: "owner"}
	begun, err := h.BeginWorkspaceTask(ctx, &v3.BeginWorkspaceTaskRequest{Scope: scope, TaskId: "turn"})
	if err != nil {
		t.Fatal(err)
	}
	read := &v3.ExecuteWorkspaceToolRequest{Scope: scope, TaskId: "turn", LeaseToken: begun.LeaseToken, Tool: &v3.ExecuteWorkspaceToolRequest_Read{Read: &v3.ReadTool{Path: "AGENTS.md"}}}
	if _, err := h.ExecuteWorkspaceTool(ctx, read); status.Code(err) != codes.NotFound {
		t.Fatalf("missing read should report NotFound, got %v", err)
	}
	bash := &v3.ExecuteWorkspaceToolRequest{Scope: scope, TaskId: "turn", LeaseToken: begun.LeaseToken, Tool: &v3.ExecuteWorkspaceToolRequest_Bash{Bash: &v3.BashTool{Command: "pwd"}}}
	if result, err := h.ExecuteWorkspaceTool(ctx, bash); err != nil || result.GetStdout() != "pwd" {
		t.Fatalf("a missing read fenced the remaining turn: %v", err)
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
