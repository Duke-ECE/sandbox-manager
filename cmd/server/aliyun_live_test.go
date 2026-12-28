package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/aliyun"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type liveStatusTransport struct {
	base http.RoundTripper
	t    *testing.T
}

func (s liveStatusTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	response, err := s.base.RoundTrip(r)
	// Never log headers, URLs, bodies, identifiers or provider error strings.
	if err != nil {
		s.t.Logf("cloud HTTP %s transport failed (%T)", r.Method, err)
	} else {
		s.t.Logf("cloud HTTP %s status=%d", r.Method, response.StatusCode)
	}
	return response, err
}

// Explicitly opt-in: creates one billable sandbox, then immediately deletes it.
// Never enable in CI. Uses the production assembly and its fixed cost limits.
func TestAlibabaLiveLifecycle(t *testing.T) {
	if os.Getenv("POLYAGENT_ALI_LIVE_TEST") != "1" {
		t.Skip("billable live test requires explicit POLYAGENT_ALI_LIVE_TEST=1")
	}
	previousTransport := http.DefaultTransport
	http.DefaultTransport = liveStatusTransport{base: previousTransport, t: t}
	defer func() { http.DefaultTransport = previousTransport }()
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		t.Fatal(err)
	}
	token := hex.EncodeToString(secret)
	t.Setenv("SANDBOX_SERVICE_TOKEN", token)
	server, svc, err := alibabaServer()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	if err := svc.Recover(ctx); err != nil {
		t.Fatalf("read-only startup preflight: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go server.Serve(lis)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	api := v3.NewSessionSandboxServiceClient(conn)
	session := fmt.Sprintf("ali-live-%d", time.Now().UnixNano())
	if _, err := api.EnsureSessionSandbox(ctx, &v3.EnsureSessionSandboxRequest{SessionId: session}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated request was not denied: %v", err)
	}
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+token))
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 20*time.Second)
		defer done()
		cleanup = metadata.NewOutgoingContext(cleanup, metadata.Pairs("authorization", "Bearer "+token))
		if _, err := api.CloseSessionSandbox(cleanup, &v3.CloseSessionSandboxRequest{SessionId: session}); err != nil {
			t.Errorf("cleanup failed; inspect owned instances before any retry: %v", err)
			return
		}
		// A fresh client refuses any remaining owned instance, including one
		// whose create response was lost. Never retry creation automatically.
		check, err := aliyun.New(aliyun.Config{APIKey: os.Getenv("POLYAGENT_ALI_SANDBOX"), Region: envOr("ALI_SANDBOX_REGION", "cn-hangzhou"), Owner: os.Getenv("ALI_SANDBOX_OWNER")})
		if err != nil {
			t.Error(err)
			return
		}
		remaining, err := check.List(cleanup)
		if err != nil || len(remaining) != 0 {
			t.Errorf("owned-resource cleanup verification failed: %v", err)
			return
		}
		t.Log("cleanup verified: no owned cloud sandboxes remain")
	}()
	ready, err := api.EnsureSessionSandbox(ctx, &v3.EnsureSessionSandboxRequest{SessionId: session})
	if err != nil || ready.GetState() != v3.SessionSandboxState_SESSION_SANDBOX_STATE_READY {
		t.Fatalf("create/initialize: %v", err)
	}
	t.Log("created one sandbox with production 300-second TTL")
	for _, item := range []struct {
		name string
		req  *v3.ExecuteToolRequest
		want string
	}{
		{"bash", &v3.ExecuteToolRequest{Tool: &v3.ExecuteToolRequest_Bash{Bash: &v3.BashTool{Command: "printf 'polyagent-aliyun-ok'"}}}, "polyagent-aliyun-ok"},
		{"write", &v3.ExecuteToolRequest{Tool: &v3.ExecuteToolRequest_Write{Write: &v3.WriteTool{Path: "smoke.txt", Content: "alpha"}}}, ""},
		{"edit", &v3.ExecuteToolRequest{Tool: &v3.ExecuteToolRequest_Edit{Edit: &v3.EditTool{Path: "smoke.txt", OldText: "alpha", NewText: "beta"}}}, ""},
		{"read", &v3.ExecuteToolRequest{Tool: &v3.ExecuteToolRequest_Read{Read: &v3.ReadTool{Path: "smoke.txt"}}}, "beta"},
	} {
		item.req.SessionId = session
		item.req.TimeoutSeconds = 10
		result, err := api.ExecuteTool(ctx, item.req)
		if err != nil {
			t.Fatalf("%s: %v", item.name, err)
		}
		if result.GetExitCode() != 0 || (item.want != "" && result.GetStdout() != item.want) {
			t.Fatalf("%s: output or exit status mismatch", item.name)
		}
		t.Logf("%s passed", item.name)
	}
}
