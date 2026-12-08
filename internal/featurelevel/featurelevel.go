// Package featurelevel tracks the cluster feature floor, which coordinates cluster-wide feature rollouts
package featurelevel

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
)

// ErrAboveReachable is returned when the cluster feature floor exceeds the highest level this node can support
var ErrAboveReachable = errors.New("the cluster feature floor is above the highest feature level this member can reach")

// Report returns the feature level a member reports: the latest level this release supports, capped by any feature-specific limits
func Report(limits ...components.FeatureLevel) components.FeatureLevel {
	level := featurelevels.Latest()
	for _, l := range limits {
		level = min(level, l.Normalize())
	}
	return level
}

// CheckReachable returns an error wrapping ErrAboveReachable when floor exceeds the highest level this node can support
func CheckReachable(floor components.FeatureLevel, reachable components.FeatureLevel) error {
	switch {
	case floor <= reachable:
		return nil
	case reachable >= featurelevels.Latest():
		return fmt.Errorf("%w: cluster feature floor is %d, but this release supports up to level %d (upgrade Francis)", ErrAboveReachable, floor, reachable)
	default:
		return fmt.Errorf("%w: cluster feature floor is %d, and this member can reach level %d", ErrAboveReachable, floor, reachable)
	}
}

// Floor tracks the cluster feature floor observed by a node and notifies subscribers in order whenever it increases
type Floor struct {
	level atomic.Int64

	mu   sync.Mutex
	subs []func(components.FeatureLevel)
}

// NewFloor returns a Floor initialized to the baseline level 0
func NewFloor() *Floor {
	return &Floor{}
}

// Get returns the current floor
func (f *Floor) Get() components.FeatureLevel {
	return components.FeatureLevel(f.level.Load())
}

// Observe updates the floor if level is higher than the current value and returns true if the floor increased
// The floor starts at 0, so negative levels never raise it
func (f *Floor) Observe(level components.FeatureLevel) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if int64(level) <= f.level.Load() {
		return false
	}
	f.level.Store(int64(level))

	for _, fn := range f.subs {
		fn(level)
	}
	return true
}

// Subscribe registers a callback invoked with the new floor whenever the floor increases
// Callbacks run under f.mu and must not call Observe
func (f *Floor) Subscribe(fn func(components.FeatureLevel)) {
	f.mu.Lock()
	f.subs = append(f.subs, fn)
	f.mu.Unlock()
}
