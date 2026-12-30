package workspaceupload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/infrastructure/memory"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

const ownerFixture = "11111111-1111-4111-8111-111111111111"
const intruderFixture = "22222222-2222-4222-8222-222222222222"
const tokenFixture = "upload-test-token-for-loopback"

type fakeBlobs map[string][]byte

func (f fakeBlobs) PutUpload(_ context.Context, key string, data []byte) error {
	f[key] = data
	return nil
}
func (f fakeBlobs) GetUpload(_ context.Context, key string, _ int64) ([]byte, error) {
	if data, ok := f[key]; ok {
		return data, nil
	}
	return nil, fs.ErrNotExist
}
func (f fakeBlobs) DeleteUpload(_ context.Context, key string) error { delete(f, key); return nil }

type directoryFixture struct {
	store *memory.WorkspaceStore
	key   sessioncube.WorkspaceKey
}

func (f *directoryFixture) Resolve(_ context.Context, k sessioncube.WorkspaceKey) (sessioncube.WorkspaceBinding, error) {
	if f.key.OwnerID == k.OwnerID && (k.SessionID == "chat-a" || k.SessionID == "chat-b") {
		return sessioncube.WorkspaceBinding{WorkspaceID: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", StorageKey: f.key.SessionID}, nil
	}
	return sessioncube.WorkspaceBinding{}, sessioncube.ErrNotFound
}
func (f *directoryFixture) Bind(ctx context.Context, k sessioncube.WorkspaceKey, _ string, state sessioncube.WorkspaceState) (sessioncube.WorkspaceBinding, error) {
	f.key = sessioncube.WorkspaceKey{DeploymentID: k.DeploymentID, OwnerID: k.OwnerID, SessionID: "project-a"}
	_, err := f.store.CompareAndSwap(ctx, f.key, 0, state)
	if err != nil {
		return sessioncube.WorkspaceBinding{}, err
	}
	return f.Resolve(ctx, k)
}
func (f *directoryFixture) ListOwned(context.Context, string, string, string, int) ([]sessioncube.WorkspaceBinding, error) {
	return nil, nil
}

type localSandbox struct{ root, id string }

func (s *localSandbox) ID() string { return s.id }
func (s *localSandbox) Run(ctx context.Context, command string, _ time.Duration) (sessioncube.CommandResult, error) {
	cmd := exec.CommandContext(ctx, "sh", "-c", strings.ReplaceAll(command, "/workspace", s.root))
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return sessioncube.CommandResult{ExitCode: exit.ExitCode(), Stderr: string(out)}, nil
	}
	return sessioncube.CommandResult{Stdout: string(out)}, err
}
func (s *localSandbox) Read(_ context.Context, name string, _ int) ([]byte, error) {
	return os.ReadFile(filepath.Join(s.root, strings.TrimPrefix(name, "/workspace/")))
}
func (s *localSandbox) Write(_ context.Context, name string, data []byte) error {
	target := filepath.Join(s.root, strings.TrimPrefix(name, "/workspace/"))
	if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
		return err
	}
	return os.WriteFile(target, data, 0600)
}
func (s *localSandbox) Kill(context.Context) error { return os.RemoveAll(s.root) }

type localProvider struct {
	t        *testing.T
	live     *localSandbox
	creates  int
	archives map[string]sessioncube.WorkspaceArchive
}

func (p *localProvider) CreateManaged(context.Context, string, string, time.Duration) (sessioncube.Sandbox, error) {
	p.creates++
	p.live = &localSandbox{root: p.t.TempDir(), id: "instance-a"}
	return p.live, nil
}
func (p *localProvider) Connect(context.Context, string) (sessioncube.Sandbox, error) {
	if p.live == nil {
		return nil, fs.ErrNotExist
	}
	return p.live, nil
}
func (p *localProvider) ResumeManaged(ctx context.Context, id, _ string, _ time.Duration) (sessioncube.Sandbox, error) {
	return p.Connect(ctx, id)
}
func (p *localProvider) PauseManaged(context.Context, string, string) error { return nil }
func (p *localProvider) DestroyManaged(ctx context.Context, _, _ string) error {
	err := p.live.Kill(ctx)
	p.live = nil
	return err
}
func (p *localProvider) Export(_ context.Context, _ string, _ sessioncube.ArchiveLimits) ([]sessioncube.WorkspaceFile, error) {
	var files []sessioncube.WorkspaceFile
	err := filepath.WalkDir(p.live.root, func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(p.live.root, name)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		files = append(files, sessioncube.WorkspaceFile{Path: rel, Data: data, Mode: 0600})
		return nil
	})
	return files, err
}
func (p *localProvider) Save(_ context.Context, key string, a sessioncube.WorkspaceArchive, _ sessioncube.ArchiveLimits) error {
	p.archives[key] = a
	return nil
}
func (p *localProvider) Load(_ context.Context, key, digest string, limits sessioncube.ArchiveLimits) ([]sessioncube.WorkspaceFile, error) {
	archive := p.archives[key]
	if archive.SHA256 != digest {
		return nil, ErrUnavailable
	}
	return sessioncube.DecodeWorkspace(archive, limits)
}

func TestSharedProjectUploadSurvivesSaveAndRelease(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("requires Python used by the sandbox provider")
	}
	ctx := context.Background()
	store := memory.NewWorkspaceStore()
	controller := sessioncube.NewController(store, "local", sessioncube.DefaultLifecyclePolicy())
	directory := &directoryFixture{store: store}
	controller.SetDirectory(directory)
	if _, err := controller.BindSession(ctx, "chat-a", ownerFixture, ""); err != nil {
		t.Fatal(err)
	}
	provider := &localProvider{t: t, archives: map[string]sessioncube.WorkspaceArchive{}}
	staging := t.TempDir()
	blobs := fakeBlobs{}
	newService := func() http.Handler {
		s, err := New(staging, tokenFixture, blobs, ManagerImporter(controller, provider, provider, "example-template"))
		if err != nil {
			t.Fatal(err)
		}
		return s.Handler()
	}
	handler := newService()
	request := func(method, url, owner string, raw []byte, code int) []byte {
		t.Helper()
		req := httptest.NewRequest(method, url, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+tokenFixture)
		req.Header.Set("X-PolyAgent-Owner", owner)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != code {
			t.Fatalf("%s %s: status %d, body %s", method, url, rec.Code, rec.Body.String())
		}
		return rec.Body.Bytes()
	}
	request("POST", "/api/uploads", ownerFixture, []byte(`{"files":[{"path":"../escape","size":0}]}`), 400)
	var batch Batch
	if err := json.Unmarshal(request("POST", "/api/uploads", ownerFixture, []byte(`{"files":[{"path":"资料/nested/data.bin","size":3},{"path":"note.txt","size":3}]}`), 201), &batch); err != nil {
		t.Fatal(err)
	}
	prefix := "/api/uploads/" + batch.ID
	request("GET", prefix, intruderFixture, nil, 404)
	request("PUT", prefix+"/files/0", ownerFixture, []byte{0, 255, 7}, 204)
	handler = newService()
	request("POST", "/internal/uploads/"+batch.ID+"/import", ownerFixture, []byte(`{"session_id":"chat-a"}`), 409)
	request("PUT", prefix+"/files/1", ownerFixture, []byte("abc"), 204)
	if provider.creates != 0 {
		t.Fatal("staging allocated a sandbox")
	}
	var result struct {
		Paths       []string
		Attachments []struct {
			Name string
			Path string
			Size int64
		}
	}
	if err := json.Unmarshal(request("POST", "/internal/uploads/"+batch.ID+"/import", ownerFixture, []byte(`{"session_id":"chat-a"}`), 200), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Paths) != 2 {
		t.Fatal("import did not return both project paths")
	}
	if len(result.Attachments) != 2 || result.Attachments[0].Name != "资料/nested/data.bin" ||
		result.Attachments[0].Path != result.Paths[0] || result.Attachments[0].Size != 3 {
		t.Fatalf("unexpected attachment metadata: %+v", result.Attachments)
	}

	readAsB := func() {
		t.Helper()
		task := "verify-" + strconv.FormatInt(time.Now().UnixNano(), 10)
		doc, err := controller.Begin(ctx, "chat-b", ownerFixture, task, time.Now().UTC())
		if err != nil {
			current, _ := controller.Status(ctx, "chat-b", ownerFixture)
			t.Fatalf("begin read (phase=%s, pending=%s, uncertain=%t, closed=%t, op=%t): %v", current.State.Lifecycle.Phase, current.State.PendingOperation, current.State.Lifecycle.TaskLeaseUncertain, current.State.AdmissionClosed, current.State.Lifecycle.OperationInFlight, err)
		}
		token := doc.State.Task.Token
		err = controller.ExecuteRead(ctx, "chat-b", ownerFixture, task, token, provider, provider, "example-template", time.Now().UTC(), func(s sessioncube.Sandbox) error {
			data, err := s.Read(ctx, result.Paths[0], 1024)
			if err != nil {
				return err
			}
			if !bytes.Equal(data, []byte{0, 255, 7}) {
				return errors.New("binary content changed")
			}
			note, err := s.Read(ctx, result.Paths[1], 1024)
			if err != nil {
				return err
			}
			if string(note) != "abc" {
				return errors.New("note changed")
			}
			return nil
		})
		if err != nil {
			t.Fatalf("execute read (creates=%d): %v", provider.creates, err)
		}
		if _, err = controller.End(ctx, "chat-b", ownerFixture, task, token, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	readAsB()
	doc, err := controller.Status(ctx, "chat-a", ownerFixture)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := controller.RequestSessionAction(ctx, "chat-a", ownerFixture, "release-upload", doc.State.Lifecycle.WorkspaceGeneration, sessioncube.ReleaseWorkspace, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := controller.RunPendingActions(ctx, provider, provider, provider, "local/", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if provider.live != nil || len(provider.archives) != 1 {
		t.Fatal("workspace did not archive and release")
	}
	readAsB()
	if provider.creates != 2 {
		t.Fatalf("expected one replacement instance, created %d total", provider.creates)
	}
}
