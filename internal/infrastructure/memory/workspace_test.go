package memory

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Duke-ECE/sandbox-manager/internal/sessioncube"
)

func workspaceFixture() (sessioncube.WorkspaceKey, sessioncube.WorkspaceState) {
	return sessioncube.WorkspaceKey{DeploymentID: "dev", SessionID: "sess-a", OwnerID: "user-a"}, sessioncube.WorkspaceState{
		ProviderID: "sb-a", Policy: sessioncube.DefaultLifecyclePolicy(),
		Lifecycle: sessioncube.LifecycleRecord{Phase: sessioncube.PhaseArchiving, PolicyRevision: "p1", WorkspaceGeneration: 1},
	}
}

func TestWorkspaceCASAndOwnerIsolation(t *testing.T) {
	ctx := context.Background()
	s := NewWorkspaceStore()
	key, state := workspaceFixture()
	one, err := s.CompareAndSwap(ctx, key, 0, state)
	if err != nil || one.Revision != 1 {
		t.Fatalf("insert: %+v %v", one, err)
	}
	if _, err := s.CompareAndSwap(ctx, key, 0, state); !errors.Is(err, sessioncube.ErrConflict) {
		t.Fatalf("duplicate insert: %v", err)
	}
	state.Lifecycle.Phase = sessioncube.PhaseSleeping
	two, err := s.CompareAndSwap(ctx, key, 1, state)
	if err != nil || two.Revision != 2 {
		t.Fatalf("update: %+v %v", two, err)
	}
	if _, err := s.CompareAndSwap(ctx, key, 1, state); !errors.Is(err, sessioncube.ErrConflict) {
		t.Fatalf("stale update: %v", err)
	}
	wrong := key
	wrong.OwnerID = "someone-else"
	if _, err := s.Load(ctx, wrong); !errors.Is(err, sessioncube.ErrNotFound) {
		t.Fatalf("owner leak: %v", err)
	}
	if _, err := s.CompareAndSwap(ctx, wrong, 2, state); !errors.Is(err, sessioncube.ErrConflict) {
		t.Fatalf("owner changed: %v", err)
	}
	got, err := s.Load(ctx, key)
	if err != nil || got.Revision != 2 || got.State.Lifecycle.Phase != sessioncube.PhaseSleeping {
		t.Fatalf("readback: %+v %v", got, err)
	}
}

func TestWorkspaceCASHasOneConcurrentWinner(t *testing.T) {
	s := NewWorkspaceStore()
	key, state := workspaceFixture()
	ctx := context.Background()
	if _, err := s.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	var wins atomic.Int32
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.CompareAndSwap(ctx, key, 1, state)
			if err == nil {
				wins.Add(1)
			} else if !errors.Is(err, sessioncube.ErrConflict) {
				t.Errorf("unexpected: %v", err)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("winners: %d", wins.Load())
	}
}

func TestWorkspacePaginationAndCancellation(t *testing.T) {
	s := NewWorkspaceStore()
	key, state := workspaceFixture()
	ctx := context.Background()
	for _, id := range []string{"sess-c", "sess-a", "sess-b"} {
		key.SessionID = id
		if _, err := s.CompareAndSwap(ctx, key, 0, state); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := s.List(ctx, "dev", "", 2)
	if err != nil || len(rows) != 2 || rows[0].SessionID != "sess-a" || rows[1].SessionID != "sess-b" {
		t.Fatalf("first page: %+v %v", rows, err)
	}
	rows, err = s.List(ctx, "dev", "sess-b", 2)
	if err != nil || len(rows) != 1 || rows[0].SessionID != "sess-c" {
		t.Fatalf("next page: %+v %v", rows, err)
	}
	rows, err = s.List(ctx, "other", "", 2)
	if err != nil || len(rows) != 0 {
		t.Fatal("cross-deployment leak")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Load(cancelled, key); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}

func TestWorkspaceArchiveCommitIsAtomicAndDetached(t *testing.T) {
	s := NewWorkspaceStore()
	key, state := workspaceFixture()
	ctx := context.Background()
	if _, err := s.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	m := sessioncube.ArchiveManifest{StorageProfile: "dev", ObjectKey: "workspaces/dev/sess-a/version.zip", SHA256: strings.Repeat("a", 64), SizeBytes: 273, Generation: 1, CommittedAt: time.Now().UTC()}
	got, err := sessioncube.CommitWorkspaceArchive(ctx, s, key, 1, m)
	if err != nil || got.Revision != 2 || got.State.Archive == nil || got.State.Lifecycle.CommittedArchive != m.ObjectKey {
		t.Fatalf("commit: %+v %v", got, err)
	}
	got.State.Archive.ObjectKey = "mutated"
	loaded, err := s.Load(ctx, key)
	if err != nil || loaded.State.Archive.ObjectKey != m.ObjectKey {
		t.Fatal("returned pointer changed stored manifest")
	}
	if _, err := sessioncube.CommitWorkspaceArchive(ctx, s, key, 1, m); !errors.Is(err, sessioncube.ErrConflict) {
		t.Fatalf("stale commit: %v", err)
	}
}

func TestWorkspaceArchiveRejectsActiveOrWrongGeneration(t *testing.T) {
	for _, change := range []func(*sessioncube.WorkspaceState){
		func(s *sessioncube.WorkspaceState) { s.Lifecycle.ActiveTasks = 1 },
		func(s *sessioncube.WorkspaceState) { s.Lifecycle.ActiveTransfers = 1 },
		func(s *sessioncube.WorkspaceState) { s.Lifecycle.TaskLeaseUncertain = true },
		func(s *sessioncube.WorkspaceState) { s.Lifecycle.WorkspaceGeneration = 2 },
		func(s *sessioncube.WorkspaceState) { s.Lifecycle.Phase = sessioncube.PhaseRunning },
	} {
		s := NewWorkspaceStore()
		key, state := workspaceFixture()
		change(&state)
		ctx := context.Background()
		if _, err := s.CompareAndSwap(ctx, key, 0, state); err != nil {
			t.Fatal(err)
		}
		m := sessioncube.ArchiveManifest{StorageProfile: "dev", ObjectKey: "workspaces/dev/a.zip", SHA256: strings.Repeat("a", 64), SizeBytes: 5, Generation: 1, CommittedAt: time.Now()}
		if _, err := sessioncube.CommitWorkspaceArchive(ctx, s, key, 1, m); err == nil {
			t.Fatal("unsafe commit accepted")
		}
		got, err := s.Load(ctx, key)
		if err != nil || got.State.Archive != nil || got.Revision != 1 {
			t.Fatal("failed commit mutated state")
		}
	}
}

func TestWorkspaceRejectsInvalidMetadata(t *testing.T) {
	s := NewWorkspaceStore()
	key, state := workspaceFixture()
	ctx := context.Background()
	bad := key
	bad.SessionID = "bad&or=anything"
	if _, err := s.CompareAndSwap(ctx, bad, 0, state); !errors.Is(err, sessioncube.ErrInvalid) {
		t.Fatal("invalid key accepted")
	}
	if _, err := s.CompareAndSwap(ctx, key, -1, state); !errors.Is(err, sessioncube.ErrInvalid) {
		t.Fatal("negative revision accepted")
	}
	if _, err := s.List(ctx, "dev", "", 0); !errors.Is(err, sessioncube.ErrInvalid) {
		t.Fatal("unbounded page accepted")
	}
	state.Lifecycle.WorkspaceGeneration = 0
	if _, err := s.CompareAndSwap(ctx, key, 0, state); !errors.Is(err, sessioncube.ErrInvalid) {
		t.Fatal("zero generation accepted")
	}
}

type unavailableWriter struct{ sessioncube.WorkspaceStore }

func (s unavailableWriter) CompareAndSwap(context.Context, sessioncube.WorkspaceKey, int64, sessioncube.WorkspaceState) (sessioncube.WorkspaceDocument, error) {
	return sessioncube.WorkspaceDocument{}, sessioncube.ErrUnready
}

func TestWorkspaceArchiveStorageFailurePreservesLastCommit(t *testing.T) {
	s := NewWorkspaceStore()
	key, state := workspaceFixture()
	ctx := context.Background()
	if _, err := s.CompareAndSwap(ctx, key, 0, state); err != nil {
		t.Fatal(err)
	}
	m := sessioncube.ArchiveManifest{StorageProfile: "dev", ObjectKey: "workspaces/dev/a.zip", SHA256: strings.Repeat("a", 64), SizeBytes: 273, Generation: 1, CommittedAt: time.Now()}
	if _, err := sessioncube.CommitWorkspaceArchive(ctx, unavailableWriter{s}, key, 1, m); !errors.Is(err, sessioncube.ErrUnready) {
		t.Fatalf("write failure hidden: %v", err)
	}
	got, err := s.Load(ctx, key)
	if err != nil || got.Revision != 1 || got.State.Archive != nil || got.State.Lifecycle.CommittedArchive != "" {
		t.Fatal("failed write marked workspace saved")
	}
}
