package main

import "testing"

func TestWorkspaceLifecycleAssemblyRegistersFencedService(t *testing.T) {
	for key, value := range map[string]string{
		"ALI_SANDBOX_OWNER": "local", "ALI_SANDBOX_TEMPLATE_ID": "base",
		"POLYAGENT_ALI_SANDBOX": "fixture", "SANDBOX_SERVICE_TOKEN": "fixture",
		"SUPABASE_URL": "http://127.0.0.1:54321", "SUPABASE_SERVICE_ROLE_KEY": "fixture",
		"POLYAGENT_OSS_BUCKET": "fixture-bucket", "POLYAGENT_OSS_PREFIX": "workspaces/dev/",
		"POLYAGENT_OSS_ACCESS_KEY_ID": "fixture", "POLYAGENT_OSS_ACCESS_KEY_SECRET": "fixture",
	} {
		t.Setenv(key, value)
	}
	assembly, err := assembleWorkspaceLifecycle()
	if err != nil {
		t.Fatal(err)
	}
	defer assembly.server.Stop()
	if _, ok := assembly.server.GetServiceInfo()["sandbox.v3.WorkspaceLifecycleService"]; !ok {
		t.Fatal("lifecycle service was not assembled")
	}
	t.Setenv("POLYAGENT_OSS_ACCESS_KEY_SECRET", "")
	if _, err := assembleWorkspaceLifecycle(); err == nil {
		t.Fatal("missing archive credentials accepted")
	}
}
