package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/aliyun"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	transportgrpc "github.com/Duke-ECE/sandbox-manager/internal/transport/grpc"
	"google.golang.org/grpc"
)

// Assembly is side-effect free: no cloud requests and no kubeconfig loading.
func alibabaServer() (*grpc.Server, *sessioncube.Service, error) {
	for _, key := range []string{"POLYAGENT_ALI_SANDBOX", "ALI_SANDBOX_OWNER", "ALI_SANDBOX_TEMPLATE_ID", "SANDBOX_SERVICE_TOKEN"} {
		if os.Getenv(key) == "" {
			return nil, nil, fmt.Errorf("%s is required in Alibaba mode", key)
		}
	}
	internetAccess, err := optionalBoolEnv("ALI_SANDBOX_INTERNET_ACCESS")
	if err != nil {
		return nil, nil, err
	}
	client, err := aliyun.New(aliyun.Config{
		APIKey: os.Getenv("POLYAGENT_ALI_SANDBOX"), Region: envOr("ALI_SANDBOX_REGION", "cn-hangzhou"),
		Owner: os.Getenv("ALI_SANDBOX_OWNER"), AllowInternetAccess: internetAccess,
	})
	if err != nil {
		return nil, nil, err
	}
	svc, err := sessioncube.New(client, sessioncube.Config{TemplateID: os.Getenv("ALI_SANDBOX_TEMPLATE_ID"), MaxSessions: 1, TTL: 300 * time.Second, MaxBytes: 1 << 20, MaxOutput: 1 << 20, MaxRun: 30 * time.Second})
	if err != nil {
		return nil, nil, err
	}
	server, err := transportgrpc.NewSessionServer(svc, os.Getenv("SANDBOX_SERVICE_TOKEN"))
	return server, svc, err
}

// optionalBoolEnv reads an optional boolean deployment setting. An unset or
// empty value returns nil so the provider default applies; a configured value
// must parse as a Go boolean (1/0, true/false, t/f, yes/no is not accepted).
func optionalBoolEnv(key string) (*bool, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return nil, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return nil, fmt.Errorf("%s must be true or false", key)
	}
	return &value, nil
}

func runAlibaba() error {
	if os.Getenv("SANDBOX_WORKSPACE_LIFECYCLE") == "1" {
		return runWorkspaceLifecycle()
	}
	server, svc, err := alibabaServer()
	if err != nil {
		return err
	}
	defer server.Stop()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	recoverCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	err = svc.Recover(recoverCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("Alibaba recovery failed: %w", err)
	}
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		return err
	}
	defer lis.Close()
	done := make(chan error, 1)
	go func() { done <- server.Serve(lis) }()
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	slog.Info("Alibaba sandbox pilot listening", "max_sessions", 1, "ttl_seconds", 300)
	for {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			// Hard-stop after a bounded drain; cloud TTL is never extended.
			timer := time.AfterFunc(5*time.Second, server.Stop)
			server.GracefulStop()
			timer.Stop()
			return nil
		case <-ticker.C:
			check, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := svc.Reconcile(check)
			cancel()
			if err != nil {
				slog.Warn("Alibaba reconciliation failed")
			}
		}
	}
}
