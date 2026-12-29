package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/aliyun"
	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/postgrest"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	transportgrpc "github.com/Duke-ECE/sandbox-manager/internal/transport/grpc"
	"google.golang.org/grpc"
)

type workspaceAssembly struct {
	server     *grpc.Server
	controller *sessioncube.Controller
	store      sessioncube.WorkspaceStore
	provider   *aliyun.Client
	archives   *aliyun.ArchiveStore
	owner      string
	prefix     string
}

func assembleWorkspaceLifecycle() (*workspaceAssembly, error) {
	owner, template := os.Getenv("ALI_SANDBOX_OWNER"), os.Getenv("ALI_SANDBOX_TEMPLATE_ID")
	if template == "" {
		return nil, sessioncube.ErrInvalid
	}
	region := envOr("ALI_SANDBOX_REGION", "cn-hangzhou")
	internetAccess, err := optionalBoolEnv("ALI_SANDBOX_INTERNET_ACCESS")
	if err != nil {
		return nil, err
	}
	provider, err := aliyun.New(aliyun.Config{
		APIKey: os.Getenv("POLYAGENT_ALI_SANDBOX"), Region: region, Owner: owner,
		AllowInternetAccess: internetAccess,
	})
	if err != nil {
		return nil, err
	}
	prefix := os.Getenv("POLYAGENT_OSS_PREFIX")
	archives, err := aliyun.NewArchiveStore(aliyun.ArchiveConfig{
		Region: region, Bucket: os.Getenv("POLYAGENT_OSS_BUCKET"), Prefix: prefix,
		AccessKeyID: os.Getenv("POLYAGENT_OSS_ACCESS_KEY_ID"), AccessKeySecret: os.Getenv("POLYAGENT_OSS_ACCESS_KEY_SECRET"),
	})
	if err != nil {
		return nil, err
	}
	store, err := postgrest.NewWorkspaceStore(os.Getenv("SUPABASE_URL"), os.Getenv("SUPABASE_SERVICE_ROLE_KEY"), nil)
	if err != nil {
		return nil, err
	}
	controller := sessioncube.NewController(store, owner, sessioncube.DefaultLifecyclePolicy())
	if os.Getenv("SANDBOX_WORKSPACE_SHARING") == "1" {
		controller.SetDirectory(store)
	}
	handler := transportgrpc.NewManagedLifecycleHandler(controller, provider, archives, template)
	handler.SetPolicyToken(os.Getenv("SANDBOX_POLICY_TOKEN"))
	server, err := transportgrpc.NewWorkspaceServer(handler, os.Getenv("SANDBOX_SERVICE_TOKEN"))
	if err != nil {
		return nil, err
	}
	return &workspaceAssembly{server: server, controller: controller, store: store, provider: provider, archives: archives, owner: owner, prefix: prefix}, nil
}

func runWorkspaceLifecycle() error {
	assembly, err := assembleWorkspaceLifecycle()
	if err != nil {
		return err
	}
	defer assembly.server.Stop()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	preflight, cancel := context.WithTimeout(ctx, 20*time.Second)
	_, err = assembly.store.List(preflight, assembly.owner, "", 1)
	if err == nil {
		err = assembly.controller.RecoverOwned(preflight, assembly.provider, time.Now().UTC())
	}
	cancel()
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		return err
	}
	defer listener.Close()
	done := make(chan error, 1)
	go func() { done <- assembly.server.Serve(listener) }()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	recoveryTicker := time.NewTicker(15 * time.Second)
	defer recoveryTicker.Stop()
	slog.Info("Local Alibaba workspace lifecycle listening")
	for {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return nil
		case now := <-recoveryTicker.C:
			check, cancel := context.WithTimeout(ctx, 20*time.Second)
			err := assembly.controller.ReconcileAbandonedCreates(check, assembly.provider, now.UTC())
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("Abandoned sandbox creation reconciliation failed")
			}
		case now := <-ticker.C:
			check, cancel := context.WithTimeout(ctx, 165*time.Second)
			err := assembly.controller.RunPendingActions(check, assembly.provider, assembly.provider, assembly.archives, assembly.prefix, now.UTC())
			if err == nil {
				err = assembly.controller.PauseIdle(check, assembly.provider, now.UTC())
			}
			if err == nil {
				err = assembly.controller.QueueExpiredSleep(check, now.UTC())
			}
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("Workspace lifecycle reconciliation failed")
			}
		}
	}
}
