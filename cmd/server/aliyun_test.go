package main

import "testing"

func TestAlibabaAssemblyWithoutKubernetes(t *testing.T) {
	t.Setenv("KUBECONFIG", "/nonexistent")
	t.Setenv("POLYAGENT_ALI_SANDBOX", "fixture-key")
	t.Setenv("ALI_SANDBOX_OWNER", "test-deploy")
	t.Setenv("ALI_SANDBOX_TEMPLATE_ID", "base")
	t.Setenv("SANDBOX_SERVICE_TOKEN", "fixture-token")
	server, svc, err := alibabaServer()
	if err != nil || svc == nil {
		t.Fatalf("assembly: %v", err)
	}
	defer server.Stop()
	if _, ok := server.GetServiceInfo()["sandbox.v3.SessionSandboxService"]; !ok {
		t.Fatal("missing v3")
	}
	t.Setenv("SANDBOX_SERVICE_TOKEN", "")
	if _, _, err := alibabaServer(); err == nil {
		t.Fatal("missing credentials must fail closed")
	}
}
