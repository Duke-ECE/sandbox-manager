package sessioncube

import (
	"context"
	"sync"
)

const ownedInventoryLoadWorkers = 8

type ownedInventoryLoad struct {
	entry InventoryEntry
	err   error
}

// OwnedInventory lists persistent workspace records for one owner. It never
// returns deployment-wide records and does not contact the provider.
func (c *Controller) OwnedInventory(ctx context.Context, owner, after string, limit int) ([]InventoryEntry, string, error) {
	if c.directory == nil || !validID(owner) || (after != "" && !ValidWorkspaceID(after)) || limit < 1 || limit > 50 {
		return nil, "", ErrInvalid
	}
	bindings, err := c.directory.ListOwned(ctx, c.deployment, owner, after, limit+1)
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(bindings) > limit {
		bindings = bindings[:limit]
		next = bindings[len(bindings)-1].WorkspaceID
	}
	if len(bindings) == 0 {
		return []InventoryEntry{}, next, nil
	}
	directory, ok := c.directory.(inventoryDirectory)
	if !ok {
		return nil, "", ErrUnready
	}
	keys := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		keys = append(keys, binding.StorageKey)
	}
	rows, err := directory.InventoryBindings(ctx, c.deployment, keys)
	if err != nil {
		return nil, "", err
	}
	byStorage := make(map[string]InventoryBinding, len(rows))
	for _, row := range rows {
		byStorage[row.StorageKey] = row
	}
	// Workspace state reads are independent. Bounded parallel reads keep the
	// owner usage page usable when an owner has many workspaces; results remain
	// in directory order.
	loads := make([]ownedInventoryLoad, len(bindings))
	jobs := make(chan int)
	var workers sync.WaitGroup
	workerCount := min(ownedInventoryLoadWorkers, len(bindings))
	for range workerCount {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				binding := bindings[index]
				doc, err := c.store.Load(ctx, WorkspaceKey{
					DeploymentID: c.deployment,
					SessionID:    binding.StorageKey,
					OwnerID:      owner,
				})
				if err != nil {
					loads[index].err = err
					continue
				}
				doc.WorkspaceID = binding.WorkspaceID
				sessions := byStorage[binding.StorageKey].Sessions
				for i := range sessions {
					sessions[i].Closed = sessions[i].Closed || sessions[i].EndedAt != nil || doc.State.ClosedSessions[sessions[i].SessionID]
				}
				loads[index] = ownedInventoryLoad{entry: InventoryEntry{Document: doc, Sessions: sessions}}
			}
		}()
	}
	for index := range bindings {
		select {
		case jobs <- index:
		case <-ctx.Done():
			close(jobs)
			workers.Wait()
			return nil, "", ctx.Err()
		}
	}
	close(jobs)
	workers.Wait()
	entries := make([]InventoryEntry, 0, len(bindings))
	for _, load := range loads {
		if load.err != nil {
			return nil, "", load.err
		}
		entries = append(entries, load.entry)
	}
	return entries, next, nil
}
