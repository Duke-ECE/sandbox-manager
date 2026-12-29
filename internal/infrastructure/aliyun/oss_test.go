package aliyun

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func TestOSSArchiveRoundTripAndIsolation(t *testing.T) {
	limits := sessioncube.ArchiveLimits{MaxBytes: 1024, MaxFileBytes: 1024, MaxFiles: 5}
	archive, err := sessioncube.EncodeWorkspace([]sessioncube.WorkspaceFile{{Path: "a.txt", Mode: 0600, Data: []byte("saved")}}, limits)
	if err != nil {
		t.Fatal(err)
	}
	var body string
	calls := 0
	store, err := NewArchiveStore(ArchiveConfig{Region: "cn-hangzhou", Bucket: "test-bucket", Prefix: "workspaces/dev/", AccessKeyID: "fixture-id", AccessKeySecret: "fixture-secret", Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Host != "test-bucket.oss-cn-hangzhou.aliyuncs.com" || r.URL.Path != "/workspaces/dev/session/version.zip" {
			t.Error("escaped configured storage scope")
		}
		if r.Method == "PUT" {
			if r.Header.Get("X-Oss-Forbid-Overwrite") != "true" {
				t.Error("immutable archive protection missing")
			}
			b, _ := io.ReadAll(r.Body)
			body = string(b)
			return reply(200, ""), nil
		}
		return reply(200, body), nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := "workspaces/dev/session/version.zip"
	if err := store.Save(ctx, key, archive, limits); err != nil {
		t.Fatal(err)
	}
	files, err := store.Load(ctx, key, archive.SHA256, limits)
	if err != nil || len(files) != 1 || string(files[0].Data) != "saved" {
		t.Fatalf("roundtrip: %v", err)
	}
	if calls != 3 {
		t.Fatalf("must verify upload with readback; requests=%d", calls)
	}
	before := calls
	for _, key := range []string{"workspaces/prod/session/file.zip", "workspaces/dev/../escape", "workspaces/dev/file?x", "/workspaces/dev/file"} {
		if err := store.Save(ctx, key, archive, limits); !errors.Is(err, sessioncube.ErrInvalid) {
			t.Error("unsafe key accepted")
		}
	}
	if calls != before {
		t.Fatal("invalid key contacted cloud")
	}
	body = "corrupted"
	if _, err := store.Load(ctx, key, archive.SHA256, limits); err == nil {
		t.Fatal("corrupt archive accepted")
	}
}

func TestOSSRejectsCorruptionAndSanitizesErrors(t *testing.T) {
	limits := sessioncube.ArchiveLimits{MaxBytes: 10, MaxFileBytes: 10, MaxFiles: 1}
	archive, _ := sessioncube.EncodeWorkspace(nil, limits)
	calls := 0
	store, err := NewArchiveStore(ArchiveConfig{Region: "cn-hangzhou", Bucket: "test-bucket", Prefix: "workspaces/dev/", AccessKeyID: "fixture-id", AccessKeySecret: "fixture-secret", Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		response := reply(403, "<Error><Code>AccessDenied</Code><Message>secret-provider-body</Message></Error>")
		response.Request = r
		return response, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	archive.Data = append(archive.Data, 'x')
	if err := store.Save(context.Background(), "workspaces/dev/f.zip", archive, limits); err == nil || calls != 0 {
		t.Fatal("invalid archive uploaded")
	}
	_, err = store.Load(context.Background(), "workspaces/dev/f.zip", strings.Repeat("a", 64), limits)
	if err == nil || strings.Contains(err.Error(), "secret-provider-body") {
		t.Fatal("unsafe provider error")
	}
}
