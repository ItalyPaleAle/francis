package internal

import (
	"context"
	"fmt"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/featurelevel"
)

// FeatureFloorStore is implemented by backing stores that persist the cluster feature floor across restarts
type FeatureFloorStore interface {
	// SaveFeatureFloor persists the cluster feature floor and whether the cluster has had a member at level 0
	SaveFeatureFloor(ctx context.Context, floor components.FeatureLevel, legacy bool) error
}

// SetFeatureFloor sets the in-memory cluster feature floor and legacy flag loaded from a backing store at startup without persisting them again
func (p *Provider) SetFeatureFloor(floor components.FeatureLevel, legacy bool) {
	p.Mu.Lock()
	defer p.Mu.Unlock()

	floor = floor.Normalize()
	if floor > p.floorState.Floor {
		p.floorState.Floor = floor
	}
	if legacy {
		p.floorState.Legacy = true
	}
}

// currentFeatureFloor returns the current cluster feature floor (at least the baseline level 0)
// Caller must hold at least a read lock on Mu
func (p *Provider) currentFeatureFloor() components.FeatureLevel {
	return p.floorState.Floor.Normalize()
}

// featureFloorDue reports whether a pending raise has reached its settle time
func (p *Provider) featureFloorDue() bool {
	p.Mu.RLock()
	defer p.Mu.RUnlock()

	return p.floorState.Due(p.Clock.Now(), p.Cfg.FeatureFloorSettle())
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

// GetFeatureFloor implements components.ManagementProvider
func (p *Provider) GetFeatureFloor(_ context.Context) (components.FeatureLevel, error) {
	p.Mu.RLock()
	defer p.Mu.RUnlock()

	return p.currentFeatureFloor(), nil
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
	st := p.floorState
	minLevel, ok := p.minLiveFeatureLevel()
	p.Mu.RUnlock()

	// Mark Legacy as soon as any live member reports level 0 so subsequent raises wait for the settle time
	next := st
	if ok && minLevel == 0 {
		next.Legacy = true
	}
	next = next.Next(minLevel, ok, p.Clock.Now(), p.Cfg.FeatureFloorSettle())
	if next.Equal(st) {
		p.floorDirty.Store(false)
		return st.Floor, nil
	}

	// Persist the floor and the legacy flag before applying them, so a restart never loads a floor lower than one already reported
	store, hasStore := p.PersistHook.(FeatureFloorStore)
	if hasStore && (next.Floor != st.Floor || next.Legacy != st.Legacy) {
		err := store.SaveFeatureFloor(ctx, next.Floor, next.Legacy)
		if err != nil {
			// Keep Legacy set in memory even on persist failure since it is monotonic
			p.Mu.Lock()
			p.floorState.Legacy = next.Legacy
			p.Mu.Unlock()
			p.floorDirty.Store(true)
			return st.Floor, fmt.Errorf("failed to persist the cluster feature floor: %w", err)
		}
	}

	p.Mu.Lock()
	p.floorState = next
	p.Mu.Unlock()
	p.floorDirty.Store(false)

	return next.Floor, nil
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
	p.floorState = featurelevel.FloorState{}
	p.floorDirty.Store(false)

	p.runtimesMu.Lock()
	clear(p.runtimes)
	p.runtimesMu.Unlock()
}
