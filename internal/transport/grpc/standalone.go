package grpc

import (
	"context"
	"crypto/subtle"
	"fmt"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

// NewSessionServer exposes only v3, with mandatory authentication for all RPCs.
// Plaintext transport is for an isolated local container network, not the Internet.
func NewSessionServer(svc *sessioncube.Service, token string) (*googlegrpc.Server, error) {
	if svc == nil || token == "" {
		return nil, fmt.Errorf("session service and service token are required")
	}
	server := authenticatedServer(token)
	v3.RegisterSessionSandboxServiceServer(server, NewSessionHandler(svc))
	return server, nil
}

func NewWorkspaceServer(handler *LifecycleHandler, token string) (*googlegrpc.Server, error) {
	if handler == nil || token == "" {
		return nil, fmt.Errorf("workspace service and service token are required")
	}
	server := authenticatedServer(token)
	v3.RegisterWorkspaceLifecycleServiceServer(server, handler)
	return server, nil
}

func authenticatedServer(token string) *googlegrpc.Server {
	authorize := func(ctx context.Context) error {
		md, _ := metadata.FromIncomingContext(ctx)
		values := md.Get("authorization")
		if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte("Bearer "+token)) != 1 {
			return status.Error(codes.Unauthenticated, "service authentication required")
		}
		return nil
	}
	server := googlegrpc.NewServer(
		googlegrpc.UnaryInterceptor(func(ctx context.Context, req any, _ *googlegrpc.UnaryServerInfo, next googlegrpc.UnaryHandler) (any, error) {
			if err := authorize(ctx); err != nil {
				return nil, err
			}
			return next(ctx, req)
		}),
		googlegrpc.StreamInterceptor(func(srv any, stream googlegrpc.ServerStream, _ *googlegrpc.StreamServerInfo, next googlegrpc.StreamHandler) error {
			if err := authorize(stream.Context()); err != nil {
				return err
			}
			return next(srv, stream)
		}),
	)
	reflection.Register(server)
	return server
}
