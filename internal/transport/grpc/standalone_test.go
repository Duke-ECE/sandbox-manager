package grpc

import (
	"context"
	"net"
	"testing"
	"time"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestStandaloneRequiresAuthForUnaryAndStreaming(t *testing.T) {
	// Status does not use the provider. Missing service is still rejected at construction.
	if _, err := NewSessionServer(nil, "token"); err == nil {
		t.Fatal("accepted nil service")
	}
	svc, _ := sessioncube.New(&authClient{}, sessioncube.Config{TemplateID: "base"})
	if _, err := NewSessionServer(svc, ""); err == nil {
		t.Fatal("accepted empty token")
	}
	server, err := NewSessionServer(svc, "fixture-service-token")
	if err != nil {
		t.Fatal(err)
	}
	for name := range server.GetServiceInfo() {
		if name == "sandbox.v1.SandboxManagerService" || name == "sandbox.v2.SandboxExecutorService" {
			t.Fatal("legacy service registered")
		}
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(lis)
	t.Cleanup(server.Stop)
	conn, err := googlegrpc.NewClient(lis.Addr().String(), googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	client := v3.NewSessionSandboxServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, token := range []string{"", "wrong"} {
		bad := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+token))
		if _, err := client.GetSessionSandboxStatus(bad, &v3.GetSessionSandboxStatusRequest{SessionId: "s"}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("unary: %v", err)
		}
		stream, err := client.GetResource(bad, &v3.GetResourceRequest{SessionId: "s", Path: "f"})
		if err == nil {
			_, err = stream.Recv()
		}
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("stream: %v", err)
		}
	}
	good := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer fixture-service-token"))
	if _, err := client.GetSessionSandboxStatus(good, &v3.GetSessionSandboxStatusRequest{SessionId: "s"}); err != nil {
		t.Fatal(err)
	}
}

type authClient struct{}

func (*authClient) Create(context.Context, string, string, time.Duration) (sessioncube.Sandbox, error) {
	return nil, sessioncube.ErrUnready
}
func (*authClient) Connect(context.Context, string) (sessioncube.Sandbox, error) {
	return nil, sessioncube.ErrUnready
}
func (*authClient) List(context.Context) (map[string]string, error) { return map[string]string{}, nil }
