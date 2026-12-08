package featurelevel

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
)

func TestFloorStateNext(t *testing.T) {
	const settle = time.Minute
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	t.Run("a cluster without level-0 members rises at once", func(t *testing.T) {
		s := FloorState{}.Next(featurelevels.TrustPQ(), true, start, settle)
		assert.Equal(t, FloorState{Floor: featurelevels.TrustPQ()}, s)

		s = s.Next(featurelevels.PQ(), true, start, settle)
		assert.Equal(t, FloorState{Floor: featurelevels.PQ()}, s)
	})

	t.Run("nothing rises without live members or while one is at the floor", func(t *testing.T) {
		s := FloorState{Legacy: true}
		assert.Equal(t, s, s.Next(0, false, start, settle))
		assert.Equal(t, s, s.Next(0, true, start, settle))

		s = FloorState{Floor: featurelevels.TrustPQ()}
		assert.Equal(t, s, s.Next(featurelevels.TrustPQ(), true, start, settle))
	})

	t.Run("after a level-0 member, a raise waits for the settle time", func(t *testing.T) {
		s := FloorState{Legacy: true}.Next(featurelevels.TrustPQ(), true, start, settle)
		assert.Equal(t, FloorState{Legacy: true, Pending: featurelevels.TrustPQ(), PendingSince: start}, s)
		assert.False(t, s.Due(start.Add(settle-time.Second), settle))

		// A recompute before the settle time changes nothing
		next := s.Next(featurelevels.TrustPQ(), true, start.Add(settle-time.Second), settle)
		assert.True(t, next.Equal(s))

		// Once the settle time has passed, the raise is due and the next recompute commits it
		assert.True(t, s.Due(start.Add(settle), settle))
		s = s.Next(featurelevels.TrustPQ(), true, start.Add(settle), settle)
		assert.Equal(t, FloorState{Floor: featurelevels.TrustPQ(), Legacy: true}, s)
		assert.False(t, s.Due(start.Add(settle), settle))
	})

	t.Run("a live member below the pending level cancels the raise", func(t *testing.T) {
		s := FloorState{Legacy: true}.Next(featurelevels.TrustPQ(), true, start, settle)

		// A host disconnected by an outage reconnects at level 0 before the settle time
		s = s.Next(0, true, start.Add(10*time.Second), settle)
		assert.Equal(t, FloorState{Legacy: true}, s)

		// Once it leaves, the wait starts over
		s = s.Next(featurelevels.TrustPQ(), true, start.Add(20*time.Second), settle)
		assert.Equal(t, start.Add(20*time.Second), s.PendingSince)
		s = s.Next(featurelevels.TrustPQ(), true, start.Add(settle), settle)
		assert.Equal(t, components.FeatureLevel(0), s.Floor)
	})

	t.Run("a member that joins at a lower level above the floor lowers the pending raise and keeps its start", func(t *testing.T) {
		s := FloorState{Legacy: true}.Next(featurelevels.PQ(), true, start, settle)
		s = s.Next(featurelevels.TrustPQ(), true, start.Add(10*time.Second), settle)
		assert.Equal(t, FloorState{Legacy: true, Pending: featurelevels.TrustPQ(), PendingSince: start}, s)

		// A higher minimum does not raise Pending because PendingSince only tracks when members reached the lower level
		s = s.Next(featurelevels.PQ(), true, start.Add(20*time.Second), settle)
		assert.Equal(t, featurelevels.TrustPQ(), s.Pending)
	})

	t.Run("committing a raise starts waiting for a higher level the members already reached", func(t *testing.T) {
		s := FloorState{Legacy: true, Pending: featurelevels.TrustPQ(), PendingSince: start}
		s = s.Next(featurelevels.PQ(), true, start.Add(settle), settle)
		assert.Equal(t, FloorState{Floor: featurelevels.TrustPQ(), Legacy: true, Pending: featurelevels.PQ(), PendingSince: start.Add(settle)}, s)

		s = s.Next(featurelevels.PQ(), true, start.Add(2*settle), settle)
		assert.Equal(t, FloorState{Floor: featurelevels.PQ(), Legacy: true}, s)
	})

	t.Run("a pending raise at or below the floor is dropped", func(t *testing.T) {
		s := FloorState{Floor: featurelevels.PQ(), Legacy: true, Pending: featurelevels.TrustPQ(), PendingSince: start}
		assert.False(t, s.Due(start.Add(settle), settle))
		assert.Equal(t, FloorState{Floor: featurelevels.PQ(), Legacy: true}, s.Next(featurelevels.PQ(), true, start, settle))
	})
}
