// Package featurelevel tracks the cluster feature floor, which gates changes that every member must support before any member can rely on them
// Each member reports the highest feature level it supports and can use right now, and the cluster records the lowest level among its live members as a floor that only rises
// Members follow the floor: a feature introduced at level N is turned on once the floor reaches N, and each feature reacts to the raise on its own, by subscribing to the member's Floor
package featurelevel

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/italypaleale/francis/components"
)

// ErrAboveReachable is returned when the cluster feature floor is above the highest level a member can reach, so the member can't keep using the features the rest of the cluster relies on
var ErrAboveReachable = errors.New("the cluster feature floor is above the highest feature level this member can reach")

// Report returns the feature level a member reports: the latest level this release supports, lowered to the limit of each feature
// A feature that needs the member to do something before it can use the feature, such as presenting new credentials, passes the highest level the member can use until it has done so
func Report(limits ...components.FeatureLevel) components.FeatureLevel {
	level := components.LatestFeatureLevel
	for _, l := range limits {
		level = min(level, l.Normalize())
	}
	return level
}

// CheckReachable returns an error wrapping ErrAboveReachable when the floor is above the highest level the member can reach
// A member below the floor can't follow the cluster, because the floor never decreases, so it must stop rather than run without features the other members rely on
func CheckReachable(floor components.FeatureLevel, reachable components.FeatureLevel) error {
	if floor <= reachable {
		return nil
	}
	if reachable >= components.LatestFeatureLevel {
		return fmt.Errorf("%w: the floor is %d, but this release of Francis supports levels up to %d, and downgrading after the floor rose is not supported: upgrade Francis", ErrAboveReachable, floor, reachable)
	}
	return fmt.Errorf("%w: the floor is %d, and this member can reach level %d", ErrAboveReachable, floor, reachable)
}

// Floor tracks the cluster feature floor a member observed, which only rises
// Subscribers are notified, in order and outside of any lock, each time the floor rises
type Floor struct {
	level atomic.Int64

	mu   sync.Mutex
	subs []func(components.FeatureLevel)
}

// NewFloor returns a Floor starting at level 1
func NewFloor() *Floor {
	f := &Floor{}
	f.level.Store(int64(components.FeatureLevelBaseline))
	return f
}

// Get returns the observed floor
func (f *Floor) Get() components.FeatureLevel {
	return components.FeatureLevel(f.level.Load())
}

// Observe records a floor reported by the provider or a runtime, and reports whether it raised the observed floor
// A lower or invalid value is ignored, since the floor never decreases, while a level above the latest this release knows is kept, so the member applies every feature it knows
func (f *Floor) Observe(level components.FeatureLevel) bool {
	if !level.Valid() {
		return false
	}

	// Serialize raises so subscribers see them in order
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

// Subscribe registers a function called with the new floor each time the floor rises
// It is called while raises are serialized, so it must not call Observe
func (f *Floor) Subscribe(fn func(components.FeatureLevel)) {
	f.mu.Lock()
	f.subs = append(f.subs, fn)
	f.mu.Unlock()
}
