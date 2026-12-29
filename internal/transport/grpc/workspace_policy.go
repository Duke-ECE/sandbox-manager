package grpc

import (
	"context"
	"crypto/subtle"
	"time"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (h *LifecycleHandler) SetPolicyToken(token string) { h.policyToken = token }

func (h *LifecycleHandler) authorizePolicy(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	tokens := md.Get("x-workspace-policy-token")
	if h.policyToken == "" || len(tokens) != 1 || subtle.ConstantTimeCompare([]byte(tokens[0]), []byte(h.policyToken)) != 1 {
		return status.Error(codes.PermissionDenied, "workspace policy credential required")
	}
	return nil
}

func policyView(revision sessioncube.PolicyRevision) *v3.WorkspacePolicyRevision {
	p := revision.Policy
	result := &v3.WorkspacePolicyRevision{Revision: revision.Revision, ActorId: revision.Actor, Policy: &v3.WorkspacePolicy{
		IdlePauseEnabled: p.IdlePauseEnabled, IdleTimeoutSeconds: p.IdleTimeoutSeconds,
		SleepRetentionSeconds: p.SleepRetentionSeconds, ProviderLeaseSeconds: p.ProviderLeaseSeconds,
		ArchiveTimeoutSeconds: p.ArchiveTimeoutSeconds,
		MaxAllocatedInstances: &p.MaxAllocatedInstances,
	}}
	if !revision.At.IsZero() {
		result.CreatedAt = timestamppb.New(revision.At)
	}
	return result
}

func (h *LifecycleHandler) GetWorkspacePolicy(ctx context.Context, _ *v3.GetWorkspacePolicyRequest) (*v3.GetWorkspacePolicyResponse, error) {
	if err := h.authorizePolicy(ctx); err != nil {
		return nil, err
	}
	policy, err := h.controller.CurrentPolicy(ctx)
	if err != nil {
		return nil, toStatus(err)
	}
	return &v3.GetWorkspacePolicyResponse{Current: policyView(policy), Bounds: []*v3.WorkspacePolicyBound{
		{Field: "idle_timeout_seconds", Minimum: 5, Maximum: 300},
		{Field: "sleep_retention_seconds", Minimum: 60, Maximum: 84000},
		{Field: "provider_lease_seconds", Minimum: 106, Maximum: 300, ConstraintCode: "lease_must_cover_archive"},
		{Field: "archive_timeout_seconds", Minimum: 15, Maximum: 120, ConstraintCode: "archive_must_fit_lease"},
		{Field: "max_allocated_instances", Maximum: sessioncube.MaxConfigurableAllocations},
	}}, nil
}

func (h *LifecycleHandler) UpdateWorkspacePolicy(ctx context.Context, req *v3.UpdateWorkspacePolicyRequest) (*v3.UpdateWorkspacePolicyResponse, error) {
	if err := h.authorizePolicy(ctx); err != nil {
		return nil, err
	}
	if req.GetPolicy() == nil {
		return nil, toStatus(sessioncube.ErrInvalid)
	}
	current, err := h.controller.CurrentPolicy(ctx)
	if err != nil {
		return nil, toStatus(err)
	}
	policy, input := current.Policy, req.GetPolicy()
	policy.IdlePauseEnabled = input.GetIdlePauseEnabled()
	policy.IdleTimeoutSeconds = input.GetIdleTimeoutSeconds()
	policy.SleepRetentionSeconds = input.GetSleepRetentionSeconds()
	policy.ProviderLeaseSeconds = input.GetProviderLeaseSeconds()
	policy.ArchiveTimeoutSeconds = input.GetArchiveTimeoutSeconds()
	if input.MaxAllocatedInstances != nil {
		policy.MaxAllocatedInstances = input.GetMaxAllocatedInstances()
	}
	next, err := h.controller.UpdatePolicy(ctx, req.GetActorId(), req.GetRequestId(), req.GetExpectedRevision(), policy, time.Now().UTC())
	if err != nil {
		return nil, toStatus(err)
	}
	return &v3.UpdateWorkspacePolicyResponse{Revision: policyView(next)}, nil
}
