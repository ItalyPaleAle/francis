package internal

import (
	"context"
	"fmt"

	"github.com/italypaleale/francis/components"
)

// FeatureFloorStore is implemented by backing stores that persist the cluster feature floor
// The floor must survive a restart, since a floor that fell back would turn off features that members already rely on, and let members without them join again
type FeatureFloorStore interface {
	// SaveFeatureFloor persists the cluster feature floor
	SaveFeatureFloor(ctx context.Context, floor components.FeatureLevel) error
}

// SetFeatureFloor sets the cluster feature floor that a backing store loaded at startup, without persisting it again
// It never lowers the floor
func (p *Provider) SetFeatureFloor(floor components.FeatureLevel) {
	p.Mu.Lock()
	defer p.Mu.Unlock()

	floor = floor.Normalize()
	if floor > p.featureFloor {
		p.featureFloor = floor
	}
}

// currentFeatureFloor returns the cluster feature floor, which is at least level 1
// It must be called while holding at least a read lock on Mu
func (p *Provider) currentFeatureFloor() components.FeatureLevel {
	return p.featureFloor.Normalize()
}

// minLiveFeatureLevel returns the lowest feature level among healthy hosts and live runtimes, and false when there are none
// A host without a recorded level, such as one loaded from the backing store after a restart, counts as level 1 until it reattaches
// It must be called while holding at least a read lock on Mu
func (p *Provider) minLiveFeatureLevel() (components.FeatureLevel, bool) {
	var (
		minLevel components.FeatureLevel
		found    bool
	)
	consider := func(l components.FeatureLevel) {
		l = l.Normalize()
		if !found || l < minLevel {
			minLevel = l
			found = true
		}
	}

	for _, h := range p.Hosts {
		if p.IsHostHealthy(h) {
			consider(h.FeatureLevel)
		}
	}

	now := p.Clock.Now()
	p.runtimesMu.Lock()
	for _, rt := range p.runtimes {
		if rt.ExpiresAt.After(now) {
			consider(rt.FeatureLevel)
		}
	}
	p.runtimesMu.Unlock()

	return minLevel, found
}

// RaiseFeatureFloor recomputes the cluster feature floor and returns it
// The new floor is the greater of the current floor and the lowest level among live members, so it never decreases, and an empty cluster leaves it unchanged
func (p *Provider) RaiseFeatureFloor(ctx context.Context) (components.FeatureLevel, error) {
	// writeMu serializes this against registrations, so no member can register between reading the minimum and raising the floor
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	return p.raiseFeatureFloorLocked(ctx)
}

// raiseFeatureFloorLocked recomputes the cluster feature floor, persisting a raise before applying it
// It must be called while holding writeMu
func (p *Provider) raiseFeatureFloorLocked(ctx context.Context) (components.FeatureLevel, error) {
	p.Mu.RLock()
	floor := p.currentFeatureFloor()
	minLevel, ok := p.minLiveFeatureLevel()
	p.Mu.RUnlock()

	if !ok || minLevel <= floor {
		return floor, nil
	}

	// Persist the raise first, so a failure leaves the floor where it was rather than raised only in memory
	store, hasStore := p.PersistHook.(FeatureFloorStore)
	if hasStore {
		err := store.SaveFeatureFloor(ctx, minLevel)
		if err != nil {
			return floor, fmt.Errorf("failed to persist the cluster feature floor: %w", err)
		}
	}

	p.Mu.Lock()
	p.featureFloor = minLevel
	p.Mu.Unlock()
	return minLevel, nil
}

// checkFeatureAdmission returns ErrFeatureLevelBelowFloor when a member's level is below the cluster floor
// It must be called while holding at least a read lock on Mu
func (p *Provider) checkFeatureAdmission(level components.FeatureLevel) error {
	floor := p.currentFeatureFloor()
	level = level.Normalize()
	if level < floor {
		return fmt.Errorf("%w: feature level %d is below the cluster feature floor %d", components.ErrFeatureLevelBelowFloor, level, floor)
	}
	return nil
}

// ResetFeatureFloorLocked resets the cluster feature floor to level 1 and forgets every runtime membership
// It exists for tests that reseed the provider, and must be called while holding the Mu write lock
func (p *Provider) ResetFeatureFloorLocked() {
	p.featureFloor = components.FeatureLevelBaseline

	p.runtimesMu.Lock()
	clear(p.runtimes)
	p.runtimesMu.Unlock()
}
