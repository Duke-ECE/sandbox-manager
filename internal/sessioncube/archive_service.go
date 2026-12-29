package sessioncube

import (
	"context"
	"time"
)

// Exporter must quiesce writers and validate filesystem boundaries before
// returning regular files. Callers must hold a durable lifecycle operation.
type WorkspaceExporter interface {
	Export(context.Context, string, ArchiveLimits) ([]WorkspaceFile, error)
}

// Save must verify a complete read-back before succeeding. It must never
// overwrite an existing version. This port does not authorize resource deletion.
type ArchiveWriter interface {
	Save(context.Context, string, WorkspaceArchive, ArchiveLimits) error
}

func SaveWorkspace(ctx context.Context, store WorkspaceStore, exporter WorkspaceExporter, writer ArchiveWriter, key WorkspaceKey, revision int64, profile, objectKey string, now time.Time, limits ArchiveLimits) (WorkspaceDocument, error) {
	if store == nil || exporter == nil || writer == nil || now.IsZero() {
		return WorkspaceDocument{}, ErrInvalid
	}
	doc, err := store.Load(ctx, key)
	if err != nil {
		return doc, err
	}
	r := doc.State.Lifecycle
	if doc.Revision != revision || r.Phase != PhaseArchiving || r.ActiveTasks != 0 || r.ActiveTransfers != 0 || r.TaskLeaseUncertain || doc.State.ProviderID == "" {
		return WorkspaceDocument{}, ErrConflict
	}
	files, err := exporter.Export(ctx, doc.State.ProviderID, limits)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	archive, err := EncodeWorkspace(files, limits)
	if err != nil {
		return WorkspaceDocument{}, err
	}
	manifest := ArchiveManifest{StorageProfile: profile, ObjectKey: objectKey, SHA256: archive.SHA256, SizeBytes: int64(len(archive.Data)), Generation: r.WorkspaceGeneration, CommittedAt: now}
	if err := manifest.Validate(); err != nil {
		return WorkspaceDocument{}, err
	}
	if err := writer.Save(ctx, objectKey, archive, limits); err != nil {
		return WorkspaceDocument{}, err
	}
	return CommitWorkspaceArchive(ctx, store, key, revision, manifest)
}
