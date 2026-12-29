package memory

import (
	"context"
	"errors"
	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
	"testing"
	"time"
)

type archiveBoundary struct {
	events []string
	fail   bool
}

func (b *archiveBoundary) Export(context.Context, string, sessioncube.ArchiveLimits) ([]sessioncube.WorkspaceFile, error) {
	b.events = append(b.events, "export")
	return []sessioncube.WorkspaceFile{{Path: "test.txt", Mode: 0600, Data: []byte("preserved")}}, nil
}
func (b *archiveBoundary) Save(context.Context, string, sessioncube.WorkspaceArchive, sessioncube.ArchiveLimits) error {
	b.events = append(b.events, "save")
	if b.fail {
		return errors.New("upload failed")
	}
	return nil
}
func TestArchiveFlowCommitsOnlyVerifiedUpload(t *testing.T) {
	for _, fail := range []bool{false, true} {
		ctx := context.Background()
		store := NewWorkspaceStore()
		key, state := workspaceFixture()
		doc, err := store.CompareAndSwap(ctx, key, 0, state)
		if err != nil {
			t.Fatal(err)
		}
		boundary := &archiveBoundary{fail: fail}
		_, err = sessioncube.SaveWorkspace(ctx, store, boundary, boundary, key, doc.Revision, "dev", "workspaces/dev/version.zip", time.Now(), sessioncube.ArchiveLimits{MaxBytes: 1024, MaxFileBytes: 1024, MaxFiles: 10})
		got, _ := store.Load(ctx, key)
		if fail {
			if err == nil || got.State.Archive != nil {
				t.Fatal("failed upload marked saved")
			}
		} else {
			if err != nil || got.State.Archive == nil || got.State.Lifecycle.CommittedGeneration != 1 {
				t.Fatalf("commit failed: %v", err)
			}
		}
		if len(boundary.events) != 2 {
			t.Fatal("missing export/upload verification boundary")
		}
	}
}
