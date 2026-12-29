package sessioncube

import (
	"context"
	"errors"
	"io/fs"
	"regexp"
	"strings"
	"time"
)

var ErrConflict = errors.New("workspace revision conflict")
var ErrCapacity = errors.New("deployment sandbox instance limit reached")

// Reserved by older deployments. Keep it out of workspace listings.
const fleetRecordID = "_polyagent_fleet"

type WorkspaceKey struct {
	DeploymentID string `json:"deployment_id"`
	SessionID    string `json:"session_id"`
	OwnerID      string `json:"owner_id"`
}

type ArchiveManifest struct {
	StorageProfile string    `json:"storage_profile"`
	ObjectKey      string    `json:"object_key"`
	SHA256         string    `json:"sha256"`
	SizeBytes      int64     `json:"size_bytes"`
	Generation     uint64    `json:"generation"`
	CommittedAt    time.Time `json:"committed_at"`
}

type WorkspaceState struct {
	Shared           bool                          `json:"shared,omitempty"`
	ClosedSessions   map[string]bool               `json:"closed_sessions,omitempty"`
	PolicyHistory    []PolicyRevision              `json:"policy_history,omitempty"`
	Operations       map[string]WorkspaceOperation `json:"operations,omitempty"`
	PendingOperation string                        `json:"pending_operation,omitempty"`
	AllocationID     string                        `json:"allocation_id,omitempty"`
	Task             *TaskLease                    `json:"task,omitempty"`
	AdmissionClosed  bool                          `json:"admission_closed,omitempty"`
	ProviderID       string                        `json:"provider_id"`
	Lifecycle        LifecycleRecord               `json:"lifecycle"`
	Policy           LifecyclePolicy               `json:"policy"`
	Archive          *ArchiveManifest              `json:"archive,omitempty"`
}

type WorkspaceDocument struct {
	WorkspaceKey
	WorkspaceID string         `json:"-"`
	Revision    int64          `json:"revision"`
	State       WorkspaceState `json:"state"`
}

// WorkspaceStore is service-only metadata, not a browser authorization boundary.
// Expected revision zero means insert-only; stale writes return ErrConflict.
// List uses session-ID keyset pagination, scoped to one deployment. It never
// resumes cloud instances. CAS fences metadata, not already-running cloud calls.
type WorkspaceStore interface {
	Load(context.Context, WorkspaceKey) (WorkspaceDocument, error)
	CompareAndSwap(context.Context, WorkspaceKey, int64, WorkspaceState) (WorkspaceDocument, error)
	// ReserveWorkspace counts existing allocations and reserves this one in
	// the same transaction. Zero in the current deployment policy is unlimited.
	ReserveWorkspace(context.Context, WorkspaceKey, int64, WorkspaceState) (WorkspaceDocument, error)
	List(context.Context, string, string, int) ([]WorkspaceDocument, error)
}

const MaxWorkspaceRevision int64 = 1<<53 - 1

func (k WorkspaceKey) Validate() error {
	if !validID(k.DeploymentID) || !validID(k.SessionID) || !validID(k.OwnerID) {
		return ErrInvalid
	}
	return nil
}
func (s WorkspaceState) Validate() error {
	r := s.Lifecycle
	if (s.ProviderID != "" && !validID(s.ProviderID)) || !validID(r.PolicyRevision) || r.WorkspaceGeneration == 0 || r.WorkspaceGeneration > uint64(MaxWorkspaceRevision) || r.ActiveTasks < 0 || r.ActiveTransfers < 0 || r.QueuedTasks < 0 || r.ArchiveAttempts < 0 {
		return ErrInvalid
	}
	switch r.Phase {
	case PhaseRunning, PhaseSleeping, PhaseArchiving, PhaseReleased, PhaseUnknown:
	default:
		return ErrInvalid
	}
	if s.Archive == nil {
		if r.CommittedArchive != "" || r.CommittedGeneration != 0 {
			return ErrInvalid
		}
	} else if err := s.Archive.Validate(); err != nil {
		return err
	} else if s.Archive.Generation > r.WorkspaceGeneration || r.CommittedArchive != s.Archive.ObjectKey || r.CommittedGeneration != s.Archive.Generation {
		return ErrInvalid
	}
	return nil
}

func (m ArchiveManifest) Validate() error {
	if !validID(m.StorageProfile) || !fs.ValidPath(m.ObjectKey) || m.ObjectKey == "." || len(m.ObjectKey) > 1024 || strings.ContainsAny(m.ObjectKey, "\\\r\n\x00") || !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(m.SHA256) || m.Generation == 0 || m.Generation > uint64(MaxWorkspaceRevision) || m.SizeBytes < 1 || m.SizeBytes > 120<<20 || m.CommittedAt.IsZero() {
		return ErrInvalid
	}
	return nil
}

func ValidateWorkspaceWrite(key WorkspaceKey, revision int64, state WorkspaceState) error {
	if err := key.Validate(); err != nil {
		return err
	}
	if revision < 0 || revision >= MaxWorkspaceRevision {
		return ErrInvalid
	}
	return state.Validate()
}

func ValidateWorkspaceReservation(key WorkspaceKey, revision int64, state WorkspaceState) error {
	if revision < 1 || key.SessionID == policyRecordID || key.SessionID == fleetRecordID ||
		!validID(state.AllocationID) || state.ProviderID != "" ||
		state.Lifecycle.Phase != PhaseReleased || !state.Lifecycle.OperationInFlight {
		return ErrInvalid
	}
	return ValidateWorkspaceWrite(key, revision, state)
}

func ValidateWorkspacePage(deployment, after string, limit int) error {
	if !validID(deployment) || (after != "" && !validID(after)) || limit < 1 || limit > 100 {
		return ErrInvalid
	}
	return nil
}

// CommitWorkspaceArchive is called only after object upload and integrity
// verification. It atomically records the latest manifest and matching workspace
// generation. Failure must never authorize provider deletion.
func CommitWorkspaceArchive(ctx context.Context, store WorkspaceStore, key WorkspaceKey, revision int64, manifest ArchiveManifest) (WorkspaceDocument, error) {
	if store == nil {
		return WorkspaceDocument{}, ErrInvalid
	}
	if err := manifest.Validate(); err != nil {
		return WorkspaceDocument{}, err
	}
	doc, err := store.Load(ctx, key)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	if doc.Revision != revision {
		return WorkspaceDocument{}, ErrConflict
	}
	r := doc.State.Lifecycle
	if r.Phase != PhaseArchiving || r.ActiveTasks != 0 || r.ActiveTransfers != 0 || r.TaskLeaseUncertain || r.WorkspaceGeneration != manifest.Generation {
		return WorkspaceDocument{}, ErrConflict
	}
	doc.State.Archive = &manifest
	doc.State.Lifecycle.CommittedArchive = manifest.ObjectKey
	doc.State.Lifecycle.CommittedGeneration = manifest.Generation
	return store.CompareAndSwap(ctx, key, revision, doc.State)
}
