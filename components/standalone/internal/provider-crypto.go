package internal

import (
	"context"
	"fmt"

	"github.com/italypaleale/francis/components"
)

// CryptoFloorStore is implemented by backing stores that persist the cluster crypto floor
// The floor must survive a restart, since a floor that fell back to 1 would let the runtime present Ed25519 again to hosts that already retired it
type CryptoFloorStore interface {
	// SaveCryptoFloor persists the cluster crypto floor
	SaveCryptoFloor(ctx context.Context, floor components.CryptoLevel) error
}

// SetCryptoFloor sets the cluster crypto floor that a backing store loaded at startup, without persisting it again
// It never lowers the floor
func (p *Provider) SetCryptoFloor(floor components.CryptoLevel) {
	p.Mu.Lock()
	defer p.Mu.Unlock()

	floor = floor.Normalize()
	if floor > p.cryptoFloor {
		p.cryptoFloor = floor
	}
}

// currentCryptoFloor returns the cluster crypto floor, which is at least level 1
// It must be called while holding at least a read lock on Mu
func (p *Provider) currentCryptoFloor() components.CryptoLevel {
	return p.cryptoFloor.Normalize()
}

// minLiveCryptoLevel returns the lowest crypto level among healthy hosts and live runtimes, and false when there are none
// A host without a recorded level, such as one loaded from the backing store after a restart, counts as level 1 until it reattaches
// It must be called while holding at least a read lock on Mu
func (p *Provider) minLiveCryptoLevel() (components.CryptoLevel, bool) {
	var (
		minLevel components.CryptoLevel
		found    bool
	)
	consider := func(l components.CryptoLevel) {
		l = l.Normalize()
		if !found || l < minLevel {
			minLevel = l
			found = true
		}
	}

	for _, h := range p.Hosts {
		if p.IsHostHealthy(h) {
			consider(h.CryptoLevel)
		}
	}

	now := p.Clock.Now()
	p.runtimesMu.Lock()
	for _, rt := range p.runtimes {
		if rt.ExpiresAt.After(now) {
			consider(rt.CryptoLevel)
		}
	}
	p.runtimesMu.Unlock()

	return minLevel, found
}

// RaiseCryptoFloor recomputes the cluster crypto floor and returns it
// The new floor is the greater of the current floor and the lowest level among live members, so it never decreases, and an empty cluster leaves it unchanged
func (p *Provider) RaiseCryptoFloor(ctx context.Context) (components.CryptoLevel, error) {
	// writeMu serializes this against registrations, so no member can register between reading the minimum and raising the floor
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	return p.raiseCryptoFloorLocked(ctx)
}

// raiseCryptoFloorLocked recomputes the cluster crypto floor, persisting a raise before applying it
// It must be called while holding writeMu
func (p *Provider) raiseCryptoFloorLocked(ctx context.Context) (components.CryptoLevel, error) {
	p.Mu.RLock()
	floor := p.currentCryptoFloor()
	minLevel, ok := p.minLiveCryptoLevel()
	p.Mu.RUnlock()

	if !ok || minLevel <= floor {
		return floor, nil
	}

	// Persist the raise first, so a failure leaves the floor where it was rather than raised only in memory
	store, hasStore := p.PersistHook.(CryptoFloorStore)
	if hasStore {
		err := store.SaveCryptoFloor(ctx, minLevel)
		if err != nil {
			return floor, fmt.Errorf("failed to persist the cluster crypto floor: %w", err)
		}
	}

	p.Mu.Lock()
	p.cryptoFloor = minLevel
	p.Mu.Unlock()
	return minLevel, nil
}

// checkCryptoAdmission returns ErrCryptoLevelBelowFloor when a member's level is below the cluster floor
// It must be called while holding at least a read lock on Mu
func (p *Provider) checkCryptoAdmission(level components.CryptoLevel) error {
	floor := p.currentCryptoFloor()
	level = level.Normalize()
	if level < floor {
		return fmt.Errorf("%w: crypto level %d is below the cluster crypto floor %d", components.ErrCryptoLevelBelowFloor, level, floor)
	}
	return nil
}

// ResetCryptoStateLocked resets the cluster crypto floor to level 1 and forgets every runtime membership
// It exists for tests that reseed the provider, and must be called while holding the Mu write lock
func (p *Provider) ResetCryptoStateLocked() {
	p.cryptoFloor = components.CryptoLevelLegacy

	p.runtimesMu.Lock()
	clear(p.runtimes)
	p.runtimesMu.Unlock()
}
