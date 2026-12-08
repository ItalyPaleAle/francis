package internal

import (
	"context"
	"fmt"

	"github.com/italypaleale/francis/components"
)

// FeatureFloorStore is implemented by backing stores that persist the cluster feature floor across restarts
type FeatureFloorStore interface {
	// SaveFeatureFloor persists the cluster feature floor
	SaveFeatureFloor(ctx context.Context, floor components.FeatureLevel) error
}

// SetFeatureFloor sets the in-memory cluster feature floor loaded from a backing store at startup without persisting it again
func (p *Provider) SetFeatureFloor(floor components.FeatureLevel) {
	p.Mu.Lock()
	defer p.Mu.Unlock()

	floor = floor.Normalize()
	if floor > p.featureFloor {
		p.featureFloor = floor
	}
}

// currentFeatureFloor returns the current cluster feature floor (at least the baseline level 0)
// Caller must hold at least a read lock on Mu
func (p *Provider) currentFeatureFloor() components.FeatureLevel {
	return p.featureFloor.Normalize()
}

// minLiveFeatureLevel returns the minimum feature level across healthy hosts and live runtimes, or false if none are live
// Caller must hold at least a read lock on Mu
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

// RaiseFeatureFloor recomputes and returns the cluster feature floor
func (p *Provider) RaiseFeatureFloor(ctx context.Context) (components.FeatureLevel, error) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	return p.raiseFeatureFloorLocked(ctx)
}

// raiseFeatureFloorLocked recomputes and persists the cluster feature floor
// Crashed members whose leases expire without unregistering keep holding the stored floor until another member joins, leaves, or changes its level
// Caller must hold writeMu
func (p *Provider) raiseFeatureFloorLocked(ctx context.Context) (components.FeatureLevel, error) {
	p.Mu.RLock()
	floor := p.currentFeatureFloor()
	minLevel, ok := p.minLiveFeatureLevel()
	p.Mu.RUnlock()

	if !ok || minLevel <= floor {
		p.floorDirty.Store(false)
		return floor, nil
	}

	store, hasStore := p.PersistHook.(FeatureFloorStore)
	if hasStore {
		err := store.SaveFeatureFloor(ctx, minLevel)
		if err != nil {
			p.floorDirty.Store(true)
			return floor, fmt.Errorf("failed to persist the cluster feature floor: %w", err)
		}
	}

	p.Mu.Lock()
	p.featureFloor = minLevel
	p.Mu.Unlock()
	p.floorDirty.Store(false)

	return minLevel, nil
}

// checkFeatureLevel returns ErrFeatureLevelBelowFloor if level is below the cluster floor
// Caller must hold at least a read lock on Mu
func (p *Provider) checkFeatureLevel(level components.FeatureLevel) error {
	floor := p.currentFeatureFloor()
	level = level.Normalize()
	if level < floor {
		return fmt.Errorf("%w: feature level %d is below the cluster feature floor %d", components.ErrFeatureLevelBelowFloor, level, floor)
	}
	return nil
}

// ResetFeatureFloorLocked resets the cluster feature floor to the baseline level 0 and clears runtime memberships for tests
// Caller must hold the Mu write lock
func (p *Provider) ResetFeatureFloorLocked() {
	p.featureFloor = 0
	p.floorDirty.Store(false)

	p.runtimesMu.Lock()
	clear(p.runtimes)
	p.runtimesMu.Unlock()
}
