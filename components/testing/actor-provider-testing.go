package comptesting

import (
	"context"
	"time"

	"github.com/italypaleale/francis/components"
)

// ActorProviderTesting extends the ActorProvider interface adding test-only methods
type ActorProviderTesting interface {
	components.ActorProvider

	// CleanupExpired performs garbage collection of expired records
	CleanupExpired(ctx context.Context) error

	// Seed seeds the data into the database
	// It also resets the cluster feature floor to level 1
	Seed(ctx context.Context, spec Spec) error

	// Now returns the current time
	// Providers that do not have a mocked clock should respond with time.Now()
	Now() time.Time

	// AdvanceClock advances the clock
	// Providers that do not have a mocked clock should sleep for the given duration
	AdvanceClock(d time.Duration) error

	// GetAllActorState returns all stored actor state
	GetAllActorState(ctx context.Context) (ActorStateSpecCollection, error)

	// GetAllHosts returns all stored hosts, host actor types, active actors, and alarms
	GetAllHosts(ctx context.Context) (Spec, error)
}

// LegacyReleaseWriter is implemented by test providers backed by a database, which can write rows the way releases without feature levels do
// The shared suite uses it to check that the fence triggers reject those writes once the floor is above level 1
type LegacyReleaseWriter interface {
	// SetFeatureFloor sets the cluster feature floor directly, the way an administrator would
	SetFeatureFloor(ctx context.Context, floor components.FeatureLevel) error

	// InsertLegacyHost inserts a live host row without a feature level
	InsertLegacyHost(ctx context.Context, hostID string, address string) error

	// TouchLegacyHost refreshes a host's health check without writing its feature level
	TouchLegacyHost(ctx context.Context, hostID string) error

	// UpsertLegacyRuntime upserts a runtime membership without a feature level
	UpsertLegacyRuntime(ctx context.Context, runtimeID string, address string, ttl time.Duration) error
}
