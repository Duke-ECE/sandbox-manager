package aliyun

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestExportUnknownInstanceDoesNotContactCloud(t *testing.T) {
	c := fixture(t, func(*http.Request) (*http.Response, error) {
		t.Error("unowned export contacted cloud")
		return reply(500, ""), nil
	})
	if _, err := c.Export(context.Background(), "unknown", sessioncube.ArchiveLimits{MaxBytes: 1024, MaxFileBytes: 1024, MaxFiles: 10}); err == nil {
		t.Fatal("unknown instance accepted")
	}
}

func TestExportScriptRejectsLinksAndBoundsFiles(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), []byte("marker"), 0600); err != nil {
		t.Fatal(err)
	}
	run := func() ([]byte, error) {
		return exec.Command("python3", "-c", workspaceExportScript, root, "1024", "1024", "10").Output()
	}
	output, err := run()
	if err != nil {
		t.Fatal(err)
	}
	var meta struct {
		Path   string `json:"path"`
		SHA256 string `json:"sha256"`
	}
	if err := json.Unmarshal(output, &meta); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(meta.Path)
	data, err := os.ReadFile(meta.Path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != meta.SHA256 {
		t.Fatal("digest mismatch")
	}
	files, err := sessioncube.DecodeWorkspace(sessioncube.WorkspaceArchive{Data: data, SHA256: meta.SHA256}, sessioncube.ArchiveLimits{MaxBytes: 1024, MaxFileBytes: 1024, MaxFiles: 10})
	if err != nil || len(files) != 1 || string(files[0].Data) != "marker" {
		t.Fatalf("export invalid: %v", err)
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := run(); err == nil {
		t.Fatal("symlink silently included or skipped")
	}
	if err := os.Remove(filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "large"), make([]byte, 1025), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := run(); err == nil {
		t.Fatal("oversize file accepted")
	}
}
