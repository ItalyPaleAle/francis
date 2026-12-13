package internal

import (
	"context"
	"time"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/backup"
)

// PayloadStore reads the data of actor state and workflow events from the backing store that the persistence hook writes to
// When a provider has one, the core keeps in memory just the metadata of each actor's state (that it exists, its expiration, and its workflow labels), and reads the payloads through it
// The core reads a payload only after the metadata in memory showed the state as live, so implementations don't need to check the expiration
type PayloadStore interface {
	// GetStateData returns the data of an actor's state, or components.ErrNoState when the backing store has none
	GetStateData(ctx context.Context, key ActorKey) ([]byte, error)

	// GetStatesData returns the data of the state of the given actors of one type, keyed by actor ID
	// Actors that have no state in the backing store are missing from the result
	GetStatesData(ctx context.Context, actorType string, actorIDs []string) (map[string][]byte, error)

	// ListWorkflowEvents returns up to limit workflow events of an actor whose sequence number is greater than afterSeq, sorted by sequence number, and whether more follow
	ListWorkflowEvents(ctx context.Context, key ActorKey, afterSeq int64, limit int) ([]components.WorkflowEvent, bool, error)

	// BeginPayloadSnapshot opens a read-only view of the backing store for a backup
	// The view includes every change persisted before it returns, and none persisted after
	BeginPayloadSnapshot(ctx context.Context) (PayloadSnapshot, error)
}

// PayloadSnapshot is a consistent, read-only view of the actor state and workflow events in the backing store
type PayloadSnapshot interface {
	// WriteStates writes to bw every actor state that is live at now
	WriteStates(ctx context.Context, now time.Time, bw *backup.Writer) error

	// WriteWorkflowEvents writes to bw the workflow events of every actor state that is live at now, sorted by actor and sequence number
	WriteWorkflowEvents(ctx context.Context, now time.Time, bw *backup.Writer) error

	// Close releases the view
	Close(ctx context.Context)
}

// payloadsInMemory reports whether the core keeps the data of actor state and workflow events in memory, which it does when there's no PayloadStore to read them back
func (p *Provider) payloadsInMemory() bool {
	return p.payloads == nil
}

// memoryStateEntry returns the copy of entry the core keeps in memory, which leaves out the data when the backing store holds it
func (p *Provider) memoryStateEntry(entry *StateEntry) *StateEntry {
	if p.payloadsInMemory() {
		return entry
	}

	return &StateEntry{
		Expiration:     entry.Expiration,
		WorkflowLabels: entry.WorkflowLabels,
	}
}
