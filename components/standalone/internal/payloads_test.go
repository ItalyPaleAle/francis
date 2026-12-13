package internal

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/ref"
)

// fakeBackingStore persists actor state into a map and serves it back, standing in for a database
type fakeBackingStore struct {
	mu   sync.Mutex
	data map[ActorKey][]byte
}

func (f *fakeBackingStore) PersistChanges(_ context.Context, changes *Changes) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	for _, key := range changes.ActorState.Delete {
		delete(f.data, key)
	}
	for _, sc := range changes.ActorState.Set {
		f.data[sc.Key] = sc.Value.Data
	}
	return nil
}

func (f *fakeBackingStore) GetStateData(_ context.Context, key ActorKey) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	data, ok := f.data[key]
	if !ok {
		return nil, components.ErrNoState
	}
	return data, nil
}

func (f *fakeBackingStore) GetStatesData(_ context.Context, actorType string, actorIDs []string) (map[string][]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	res := make(map[string][]byte, len(actorIDs))
	for _, actorID := range actorIDs {
		data, ok := f.data[NewActorKey(actorType, actorID)]
		if ok {
			res[actorID] = data
		}
	}
	return res, nil
}

func (f *fakeBackingStore) ListWorkflowEvents(context.Context, ActorKey, int64, int) ([]components.WorkflowEvent, bool, error) {
	return nil, false, nil
}

func (f *fakeBackingStore) BeginPayloadSnapshot(context.Context) (PayloadSnapshot, error) {
	return nil, errors.New("snapshots are not supported by the fake store")
}

// deleteBehindMemory removes an actor's state from the store only, like a deletion that was persisted but not yet applied in memory
func (f *fakeBackingStore) deleteBehindMemory(key ActorKey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.data, key)
}

func TestPayloadStoreReadsRacingWithDeletion(t *testing.T) {
	const actorType = "T"
	ctx := t.Context()

	// Create a provider whose payloads live in the fake store, and store three actors' state
	store := &fakeBackingStore{data: make(map[ActorKey][]byte)}
	p, err := NewProvider(slog.New(slog.DiscardHandler), ProviderOptions{
		PersistHook:  store,
		PayloadStore: store,
	}, components.NewProviderConfig())
	require.NoError(t, err)
	for _, actorID := range []string{"a", "b", "c"} {
		err = p.SetState(ctx, ref.NewActorRef(actorType, actorID), []byte("data-"+actorID), components.SetStateOpts{})
		require.NoError(t, err)
	}

	// The state of b is deleted in the store while memory still lists it as live
	store.deleteBehindMemory(NewActorKey(actorType, "b"))

	t.Run("get returns ErrNoState", func(t *testing.T) {
		_, err := p.GetState(ctx, ref.NewActorRef(actorType, "b"))
		require.ErrorIs(t, err, components.ErrNoState)
	})

	t.Run("a listing with data leaves the actor out", func(t *testing.T) {
		res, err := p.ListStates(ctx, components.ListStatesReq{ActorType: actorType, IncludeData: true})
		require.NoError(t, err)
		require.Len(t, res.States, 2)
		assert.Equal(t, "a", res.States[0].ActorID)
		assert.Equal(t, []byte("data-a"), res.States[0].Data)
		assert.Equal(t, "c", res.States[1].ActorID)
		assert.Equal(t, []byte("data-c"), res.States[1].Data)
		assert.False(t, res.HasMore)
	})
}
