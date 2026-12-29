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

func TestInternetAccessSettingParsesOptionalBoolean(t *testing.T) {
	t.Setenv("ALI_SANDBOX_INTERNET_ACCESS", "")
	if value, err := optionalBoolEnv("ALI_SANDBOX_INTERNET_ACCESS"); err != nil || value != nil {
		t.Fatalf("unset setting = %v, %v; want nil default", value, err)
	}
	t.Setenv("ALI_SANDBOX_INTERNET_ACCESS", "0")
	if value, err := optionalBoolEnv("ALI_SANDBOX_INTERNET_ACCESS"); err != nil || value == nil || *value {
		t.Fatalf("disabled setting = %v, %v; want false", value, err)
	}
	t.Setenv("ALI_SANDBOX_INTERNET_ACCESS", "true")
	if value, err := optionalBoolEnv("ALI_SANDBOX_INTERNET_ACCESS"); err != nil || value == nil || !*value {
		t.Fatalf("enabled setting = %v, %v; want true", value, err)
	}
	t.Setenv("ALI_SANDBOX_INTERNET_ACCESS", "sometimes")
	if _, err := optionalBoolEnv("ALI_SANDBOX_INTERNET_ACCESS"); err == nil {
		t.Fatal("invalid setting was accepted")
	}
}
