package featurelevel

import (
	"time"

	"github.com/italypaleale/francis/components"
)

// FloorState tracks the stored cluster feature floor and any pending raise waiting to settle
// Postgres mirrors these transitions in SQL via feature_floor_next_v1
type FloorState struct {
	// Floor is the current cluster feature floor
	Floor components.FeatureLevel
	// Legacy is set once any level 0 member has joined the cluster, requiring future raises to wait for the settle time
	Legacy bool
	// Pending is the target level waiting to settle, or 0 when no raise is pending
	Pending components.FeatureLevel
	// PendingSince is when all live members first reached Pending or above, or zero when no raise is pending
	PendingSince time.Time
}

// Next returns the updated floor state given the minimum live member level minLevel (ok is false when no members are live)
// Clusters that have never had a level 0 member advance immediately
// Once a level 0 member has joined, raises wait until all live members remain at or above the new level for settle
// This gives level 0 members disconnected past the health check deadline time to reconnect and cancel the raise before it commits
func (s FloorState) Next(minLevel components.FeatureLevel, ok bool, now time.Time, settle time.Duration) FloorState {
	// Clear stale pending state if the floor already caught up
	if s.Pending <= s.Floor {
		s = s.withoutPending()
	}

	// Cancel any pending raise when no members are live or the minimum is at or below the floor
	if !ok || minLevel <= s.Floor {
		return s.withoutPending()
	}

	// Clusters without level 0 history advance immediately
	if !s.Legacy {
		s.Floor = minLevel
		return s.withoutPending()
	}

	// Start a pending raise, or cap an existing one at the lower minimum without resetting PendingSince
	switch {
	case s.Pending == 0:
		s.Pending = minLevel
		s.PendingSince = now
	case minLevel < s.Pending:
		s.Pending = minLevel
	}

	// Commit the pending raise once settled, and start a new settle window if members already report a higher level
	if now.Sub(s.PendingSince) >= settle {
		s.Floor = s.Pending
		s = s.withoutPending()
		if minLevel > s.Floor {
			s.Pending = minLevel
			s.PendingSince = now
		}
	}

	return s
}

// Due reports whether a pending raise has reached its settle time
func (s FloorState) Due(now time.Time, settle time.Duration) bool {
	return s.Pending > s.Floor && now.Sub(s.PendingSince) >= settle
}

// Equal reports whether s and o represent the same state
func (s FloorState) Equal(o FloorState) bool {
	return s.Floor == o.Floor &&
		s.Legacy == o.Legacy &&
		s.Pending == o.Pending &&
		s.PendingSince.Equal(o.PendingSince)
}

// withoutPending returns the state with no pending raise
func (s FloorState) withoutPending() FloorState {
	s.Pending = 0
	s.PendingSince = time.Time{}
	return s
}
