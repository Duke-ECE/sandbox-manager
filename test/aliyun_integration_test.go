package test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	v3 "github.com/Duke-ECE/protos/gen/go/sandbox/v3"
	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/aliyun"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	transportgrpc "github.com/Duke-ECE/sandbox-manager/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type localAliTransport struct{ target *url.URL }

func (t localAliTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	copy := r.Clone(r.Context())
	copy.URL.Scheme = t.target.Scheme
	copy.URL.Host = t.target.Host
	return http.DefaultTransport.RoundTrip(copy)
}

// Real TCP gRPC + real SDK + local HTTP cloud boundary. No real credentials.
func TestAlibabaSessionLifecycleOverTCP(t *testing.T) {
	var mu sync.Mutex
	exists := false
	files := map[string]string{}
	cloud := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /v2/sandboxes":
			io.WriteString(w, `[]`)
		case "POST /sandboxes":
			exists = true
			w.WriteHeader(201)
			io.WriteString(w, `{"sandboxID":"sb-1","envdVersion":"0.6.4"}`)
		case "GET /sandboxes/sb-1":
			if !exists {
				w.WriteHeader(404)
				return
			}
			io.WriteString(w, `{"sandboxID":"sb-1"}`)
		case "DELETE /sandboxes/sb-1":
			exists = false
			w.WriteHeader(204)
		case "POST /filesystem.Filesystem/MakeDir":
			io.WriteString(w, `{}`)
		case "POST /files":
			b, _ := io.ReadAll(r.Body)
			files[r.URL.Query().Get("path")] = string(b)
			io.WriteString(w, `[{"name":"f","path":"/workspace/f","type":"file"}]`)
		case "GET /files":
			io.WriteString(w, files[r.URL.Query().Get("path")])
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer cloud.Close()
	target, _ := url.Parse(cloud.URL)
	provider, err := aliyun.New(aliyun.Config{APIKey: "fixture", Region: "cn-hangzhou", Owner: "integration", Transport: localAliTransport{target}})
	if err != nil {
		t.Fatal(err)
	}
	svc, err := sessioncube.New(provider, sessioncube.Config{TemplateID: "base", MaxSessions: 1, TTL: 300 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := svc.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	server, err := transportgrpc.NewSessionServer(svc, "fixture-token")
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(lis)
	defer server.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	api := v3.NewSessionSandboxServiceClient(conn)
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer fixture-token"))
	if _, err := api.EnsureSessionSandbox(ctx, &v3.EnsureSessionSandboxRequest{SessionId: "s"}); err != nil {
		t.Fatal(err)
	}
	if _, err := api.EnsureSessionSandbox(ctx, &v3.EnsureSessionSandboxRequest{SessionId: "other"}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("quota: %v", err)
	}
	_, err = api.ExecuteTool(ctx, &v3.ExecuteToolRequest{SessionId: "s", Tool: &v3.ExecuteToolRequest_Write{Write: &v3.WriteTool{Path: "f", Content: "alpha"}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = api.ExecuteTool(ctx, &v3.ExecuteToolRequest{SessionId: "s", Tool: &v3.ExecuteToolRequest_Edit{Edit: &v3.EditTool{Path: "f", OldText: "alpha", NewText: "beta"}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := api.ExecuteTool(ctx, &v3.ExecuteToolRequest{SessionId: "s", Tool: &v3.ExecuteToolRequest_Read{Read: &v3.ReadTool{Path: "f"}}})
	if err != nil || got.GetStdout() != "beta" {
		t.Fatalf("read=%v err=%v", got, err)
	}
	_, err = api.ExecuteTool(ctx, &v3.ExecuteToolRequest{SessionId: "s", Tool: &v3.ExecuteToolRequest_Read{Read: &v3.ReadTool{Path: "../escape"}}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("path validation: %v", err)
	}
	_, err = api.ExecuteTool(ctx, &v3.ExecuteToolRequest{SessionId: "s", Tool: &v3.ExecuteToolRequest_Write{Write: &v3.WriteTool{Path: "large", Content: strings.Repeat("x", (1<<20)+1)}}})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("file bound: %v", err)
	}
	if _, err := api.CloseSessionSandbox(ctx, &v3.CloseSessionSandboxRequest{SessionId: "s"}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if exists {
		t.Fatal("cloud instance not deleted")
	}
}
