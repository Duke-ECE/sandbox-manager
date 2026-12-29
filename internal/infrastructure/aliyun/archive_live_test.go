package aliyun

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	e2b "github.com/aliyun-fc/e2b-go-sdk"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
)

// Tests explicit tiny files, not recursive export, durable commit, or automatic
// scheduling. Two sequential paid instances, never simultaneous; one tiny OSS
// object. Both cloud resources and the object are removed and checked afterward.
func TestAlibabaLiveArchiveRestore(t *testing.T) {
	if os.Getenv("POLYAGENT_ALI_ARCHIVE_LIVE_TEST") != "1" {
		t.Skip("requires explicit paid archive test authorization")
	}
	for _, key := range []string{"POLYAGENT_OSS_ACCESS_KEY_ID", "POLYAGENT_OSS_ACCESS_KEY_SECRET", "ALI_SANDBOX_TEMPLATE_ID"} {
		if os.Getenv(key) == "" {
			t.Fatal("missing required live test configuration")
		}
	}
	if os.Getenv("POLYAGENT_OSS_REGION") != "cn-hangzhou" || os.Getenv("ALI_SANDBOX_REGION") != "cn-hangzhou" || os.Getenv("POLYAGENT_OSS_BUCKET") != "polyagent-dev-workspaces" || os.Getenv("POLYAGENT_OSS_PREFIX") != "workspaces/dev/" || os.Getenv("POLYAGENT_OSS_ENDPOINT") != "https://oss-cn-hangzhou.aliyuncs.com" {
		t.Fatal("probe is restricted to the prepared Hangzhou development storage profile")
	}
	c, err := New(Config{APIKey: os.Getenv("POLYAGENT_ALI_SANDBOX"), Region: os.Getenv("ALI_SANDBOX_REGION"), Owner: os.Getenv("ALI_SANDBOX_OWNER")})
	if err != nil {
		t.Fatal("invalid sandbox configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	states := []e2b.SandboxState{e2b.SandboxStateRunning, e2b.SandboxStatePaused}
	page, err := c.sdk.ListSandboxes(ctx, &e2b.SandboxQuery{Metadata: map[string]string{ownerKey: c.owner}, State: states}, 100, "")
	if err != nil || len(page.Items) > 0 || page.HasNext {
		t.Fatal("preflight failed or owned instances remain; no allocation permitted")
	}
	store := oss.NewClient(oss.LoadDefaultConfig().WithRegion("cn-hangzhou").WithEndpoint(os.Getenv("POLYAGENT_OSS_ENDPOINT")).WithRetryMaxAttempts(1).
		WithCredentialsProvider(credentials.NewStaticCredentialsProvider(os.Getenv("POLYAGENT_OSS_ACCESS_KEY_ID"), os.Getenv("POLYAGENT_OSS_ACCESS_KEY_SECRET"))).
		WithHttpClient(&http.Client{Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}))
	bucket := os.Getenv("POLYAGENT_OSS_BUCKET")
	session := fmt.Sprintf("archive-probe-%d", time.Now().UnixNano())
	key := "workspaces/dev/_verification/" + session + ".zip"
	var ids []string
	uploadAttempted := false
	defer func() {
		if !uploadAttempted {
			return
		}
		cleanup, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		if _, err := store.DeleteObject(cleanup, &oss.DeleteObjectRequest{Bucket: oss.Ptr(bucket), Key: oss.Ptr(key)}); err != nil {
			t.Errorf("exact OSS cleanup failed (%T)", err)
			return
		}
		if exists, err := store.IsObjectExist(cleanup, bucket, key); err != nil || exists {
			t.Error("OSS test object absence not confirmed")
		} else {
			t.Log("exact OSS test archive removed; absence verified")
		}
	}()
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 60*time.Second)
		defer done()
		// Exact IDs plus tagged lookup cover a lost create response without
		// touching any other session's files or sandbox.
		for _, id := range ids {
			if _, err := c.sdk.KillSandbox(cleanup, id); err != nil {
				t.Errorf("exact sandbox cleanup failed (%T)", err)
			}
		}
		query := &e2b.SandboxQuery{Metadata: map[string]string{ownerKey: c.owner, sessionKey: session}, State: states}
		left, err := c.sdk.ListSandboxes(cleanup, query, 100, "")
		if err != nil || left.HasNext {
			t.Error("sandbox cleanup lookup uncertain; no new paid tests")
			return
		}
		for _, item := range left.Items {
			if item.Metadata[ownerKey] != c.owner || item.Metadata[sessionKey] != session {
				t.Error("cleanup ownership mismatch")
				return
			}
			if _, err := c.sdk.KillSandbox(cleanup, item.SandboxID); err != nil {
				t.Errorf("tagged cleanup failed (%T)", err)
			}
		}
		left, err = c.sdk.ListSandboxes(cleanup, query, 100, "")
		if err != nil || len(left.Items) != 0 || left.HasNext {
			t.Error("remaining sandbox state uncertain; do not retry")
		} else {
			t.Log("cleanup verified: no running or paused archive probe instances")
		}
	}()
	first, err := c.Create(ctx, session, os.Getenv("ALI_SANDBOX_TEMPLATE_ID"), 300*time.Second)
	if err != nil {
		t.Fatalf("first create failed (%T)", err)
	}
	ids = append(ids, first.ID())
	files := []sessioncube.WorkspaceFile{{Path: "notes/hello.txt", Mode: 0644, Data: []byte("persisted via OSS")}, {Path: "data.bin", Mode: 0644, Data: []byte{0, 1, 2, 255}}}
	for i := range files {
		if err := first.Write(ctx, "/workspace/"+files[i].Path, files[i].Data); err != nil {
			t.Fatalf("write failed (%T)", err)
		}
		data, err := first.Read(ctx, "/workspace/"+files[i].Path, 1024)
		if err != nil || !bytes.Equal(data, files[i].Data) {
			t.Fatal("source file verification failed")
		}
		files[i].Data = data
	}
	limits := sessioncube.ArchiveLimits{MaxBytes: 1024, MaxFileBytes: 512, MaxFiles: 10}
	archive, err := sessioncube.EncodeWorkspace(files, limits)
	if err != nil {
		t.Fatal("encoding failed")
	}
	uploadAttempted = true
	if _, err := store.PutObject(ctx, &oss.PutObjectRequest{Bucket: oss.Ptr(bucket), Key: oss.Ptr(key), Body: bytes.NewReader(archive.Data), ForbidOverwrite: oss.Ptr("true")}); err != nil {
		t.Fatalf("OSS upload failed (%T)", err)
	}
	download := func() []sessioncube.WorkspaceFile {
		result, err := store.GetObject(ctx, &oss.GetObjectRequest{Bucket: oss.Ptr(bucket), Key: oss.Ptr(key)})
		if err != nil {
			t.Fatalf("OSS download failed (%T)", err)
		}
		data, readErr := io.ReadAll(io.LimitReader(result.Body, 16385))
		closeErr := result.Body.Close()
		if readErr != nil || closeErr != nil || len(data) > 16384 {
			t.Fatal("OSS bounded read failed")
		}
		decoded, err := sessioncube.DecodeWorkspace(sessioncube.WorkspaceArchive{Data: data, SHA256: archive.SHA256}, limits)
		if err != nil {
			t.Fatal("OSS archive integrity verification failed")
		}
		return decoded
	}
	_ = download()
	t.Logf("OSS upload/readback verified (%d archive bytes); no secrets sent into sandbox", len(archive.Data))
	if err := first.Kill(ctx); err != nil {
		t.Fatalf("source destroy failed (%T)", err)
	}
	if _, err := c.sdk.GetSandboxInfo(ctx, first.ID()); !errors.Is(safeError(ctx, err), sessioncube.ErrNotFound) {
		t.Fatal("source deletion not confirmed; refusing replacement")
	}
	second, err := c.Create(ctx, session, os.Getenv("ALI_SANDBOX_TEMPLATE_ID"), 300*time.Second)
	if err != nil {
		t.Fatalf("replacement create failed (%T)", err)
	}
	ids = append(ids, second.ID())
	if second.ID() == first.ID() {
		t.Fatal("expected a distinct replacement instance")
	}
	for _, file := range download() {
		if err := second.Write(ctx, "/workspace/"+file.Path, file.Data); err != nil {
			t.Fatalf("restore failed (%T)", err)
		}
		got, err := second.Read(ctx, "/workspace/"+file.Path, 1024)
		if err != nil || !bytes.Equal(got, file.Data) {
			t.Fatal("restored file verification failed")
		}
	}
	t.Log("destroy/recreate/download/restore passed for text and binary files")
}
