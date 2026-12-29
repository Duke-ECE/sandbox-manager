package sessioncube

import (
	"context"
	"strings"
	"time"
)

type InventorySession struct {
	SessionID string     `json:"session_id"`
	EndedAt   *time.Time `json:"ended_at"`
	Closed    bool       `json:"-"`
}

type InventoryBinding struct {
	WorkspaceBinding
	Sessions []InventorySession `json:"sandbox_workspace_bindings"`
}

type inventoryDirectory interface {
	InventoryBindings(ctx context.Context, deployment string, keys []string) ([]InventoryBinding, error)
}

type InventoryEntry struct {
	Document WorkspaceDocument
	Sessions []InventorySession
}

// Inventory reads the persistent manager state without contacting the provider.
func (c *Controller) Inventory(ctx context.Context, after string, limit int) ([]InventoryEntry, string, error) {
	if limit < 1 || limit > 50 || ValidateWorkspacePage(c.deployment, after, limit) != nil {
		return nil, "", ErrInvalid
	}
	var docs []WorkspaceDocument
	cursor := after
	for len(docs) <= limit {
		batch, err := c.store.List(ctx, c.deployment, cursor, limit+3)
		if err != nil {
			return nil, "", err
		}
		if len(batch) == 0 {
			break
		}
		for _, doc := range batch {
			if internalInventorySession(doc.SessionID) {
				continue
			}
			docs = append(docs, doc)
			if len(docs) > limit {
				break
			}
		}
		if len(docs) > limit || len(batch) < limit+3 {
			break
		}
		cursor = batch[len(batch)-1].SessionID
	}
	next := ""
	if len(docs) > limit {
		docs = docs[:limit]
		next = docs[len(docs)-1].SessionID
	}
	bindings := make(map[string]InventoryBinding, len(docs))
	if c.directory != nil && len(docs) > 0 {
		directory, ok := c.directory.(inventoryDirectory)
		if !ok {
			return nil, "", ErrUnready
		}
		keys := make([]string, 0, len(docs))
		for _, doc := range docs {
			keys = append(keys, doc.SessionID)
		}
		rows, err := directory.InventoryBindings(ctx, c.deployment, keys)
		if err != nil {
			return nil, "", err
		}
		for _, row := range rows {
			bindings[row.StorageKey] = row
		}
	}
	entries := make([]InventoryEntry, 0, len(docs))
	for _, doc := range docs {
		binding, shared := bindings[doc.SessionID]
		doc.WorkspaceID = binding.WorkspaceID
		sessions := binding.Sessions
		if !shared {
			sessions = []InventorySession{{SessionID: doc.SessionID, Closed: doc.State.AdmissionClosed}}
		}
		for i := range sessions {
			session := &sessions[i]
			session.Closed = session.Closed || session.EndedAt != nil || doc.State.ClosedSessions[session.SessionID]
		}
		entries = append(entries, InventoryEntry{Document: doc, Sessions: sessions})
	}
	return entries, next, nil
}

func internalInventorySession(sessionID string) bool {
	return sessionID == policyRecordID || sessionID == fleetRecordID || strings.HasPrefix(sessionID, ownerPolicyRecordPrefix)
}
