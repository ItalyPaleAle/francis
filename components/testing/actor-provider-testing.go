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
	// It also resets the cluster feature floor to the baseline level 0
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

// LegacyReleaseWriter is implemented by database-backed test providers to simulate writes from releases that predate feature levels
type LegacyReleaseWriter interface {
	// SetFeatureFloor sets the cluster feature floor directly in the database
	SetFeatureFloor(ctx context.Context, floor components.FeatureLevel) error

	// InsertLegacyHost inserts a host row with a NULL feature level
	InsertLegacyHost(ctx context.Context, hostID string, address string) error

	// TouchLegacyHost updates a host's health check without setting its feature level
	TouchLegacyHost(ctx context.Context, hostID string) error

	// UpsertLegacyRuntime upserts a runtime membership with a NULL feature level
	UpsertLegacyRuntime(ctx context.Context, runtimeID string, address string, ttl time.Duration) error

	// DeleteLegacyHost deletes a host row directly, the way releases before feature levels unregistered cleanly without calling RaiseFeatureFloor
	DeleteLegacyHost(ctx context.Context, hostID string) error

	// DeleteLegacyRuntime deletes a runtime membership row directly, the way releases before feature levels unregistered cleanly without calling RaiseFeatureFloor
	DeleteLegacyRuntime(ctx context.Context, runtimeID string, address string) error
}
