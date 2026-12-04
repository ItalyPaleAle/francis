package comptesting

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
)

// leveledRegisterReq builds a RegisterHostReq at the given feature level
func leveledRegisterReq(address string, level components.FeatureLevel) components.RegisterHostReq {
	return components.RegisterHostReq{
		Address:      address,
		ActorTypes:   []components.ActorHostType{{ActorType: "TestActor", IdleTimeout: time.Minute}},
		FeatureLevel: level,
	}
}

// TestFeatureFloor exercises the cluster feature floor: how it rises, that it never falls, and how it gates admission
func (s Suite) TestFeatureFloor(t *testing.T) {
	// raise recomputes the floor and returns it
	raise := func(t *testing.T) components.FeatureLevel {
		t.Helper()
		floor, err := s.p.RaiseFeatureFloor(t.Context())
		require.NoError(t, err)
		return floor
	}

	// healthCheck refreshes a host's health check, reporting a feature level when one is given
	healthCheck := func(t *testing.T, hostID string, level components.FeatureLevel) {
		t.Helper()
		err := s.p.UpdateActorHost(t.Context(), hostID, components.UpdateActorHostReq{
			UpdateLastHealthCheck: true,
			FeatureLevel:          level,
		})
		require.NoError(t, err)
	}

	t.Run("starts at level 1 and an empty cluster leaves it unchanged", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		assert.Equal(t, components.FeatureLevelBaseline, raise(t))
	})

	t.Run("rises only once every live host reports the level", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A host at level 1 holds the floor while a host at level 2 joins
		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelBaseline))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelBaseline, a.FeatureFloor)
		b, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", components.FeatureLevelTrustPQ))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelBaseline, b.FeatureFloor)
		assert.Equal(t, components.FeatureLevelBaseline, raise(t))

		// Once the first host reports level 2 with its health check, the floor follows
		healthCheck(t, a.HostID, components.FeatureLevelTrustPQ)
		assert.Equal(t, components.FeatureLevelTrustPQ, raise(t))

		// Hosts list their recorded level
		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 2)
		for _, h := range hosts {
			assert.Equal(t, components.FeatureLevelTrustPQ, h.FeatureLevel)
		}

		// Level 3 needs both hosts too
		healthCheck(t, a.HostID, components.FeatureLevelPQ)
		assert.Equal(t, components.FeatureLevelTrustPQ, raise(t))
		healthCheck(t, b.HostID, components.FeatureLevelPQ)
		assert.Equal(t, components.FeatureLevelPQ, raise(t))

		details, err := s.p.GetHostDetails(t.Context(), a.HostID)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelPQ, details.FeatureLevel)
	})

	t.Run("a health check without a level keeps the recorded one", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelPQ))
		require.NoError(t, err)
		healthCheck(t, a.HostID, components.FeatureLevelUnknown)

		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		assert.Equal(t, components.FeatureLevelPQ, hosts[0].FeatureLevel)
	})

	t.Run("records levels from newer releases", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A level this release doesn't know is recorded as reported and the floor follows it, so later releases can add levels without a migration
		newer := components.LatestFeatureLevel + 1
		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", newer))
		require.NoError(t, err)
		assert.Equal(t, newer, a.FeatureFloor)
		assert.Equal(t, newer, raise(t))

		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		assert.Equal(t, newer, hosts[0].FeatureLevel)

		// A member at the latest level this release knows is then below the floor
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", components.LatestFeatureLevel))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
	})

	t.Run("never decreases and rejects members below it", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelTrustPQ))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelTrustPQ, a.FeatureFloor)

		// A member below the floor is rejected, and nothing is registered
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", components.FeatureLevelBaseline))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		assert.Len(t, hosts, 1)

		// A zero level counts as level 1
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", components.FeatureLevelUnknown))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)

		// Removing every member leaves the floor where it was
		err = s.p.UnregisterHost(t.Context(), a.HostID, components.UnregisterHostOpts{})
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelTrustPQ, raise(t))
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", components.FeatureLevelBaseline))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
	})

	t.Run("checks the level when reattaching", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelTrustPQ))
		require.NoError(t, err)

		// A reattach at the same level succeeds and keeps the identity
		req := leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelTrustPQ)
		req.ExistingHostID = a.HostID
		res, err := s.p.RegisterHost(t.Context(), req)
		require.NoError(t, err)
		assert.True(t, res.Reattached)
		assert.Equal(t, components.FeatureLevelTrustPQ, res.FeatureFloor)

		// A reattach below the floor is rejected
		req.FeatureLevel = components.FeatureLevelBaseline
		_, err = s.p.RegisterHost(t.Context(), req)
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)

		// A reattach at a higher level records it
		req.FeatureLevel = components.FeatureLevelPQ
		_, err = s.p.RegisterHost(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelPQ, raise(t))
	})

	t.Run("counts runtime memberships until they expire", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A runtime at level 1 holds the floor even though every host is at level 2
		err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    "rt-legacy",
			Address:      "10.9.1.1:7000",
			TTL:          10 * time.Second,
			FeatureLevel: components.FeatureLevelBaseline,
		})
		require.NoError(t, err)
		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelTrustPQ))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelBaseline, a.FeatureFloor)
		assert.Equal(t, components.FeatureLevelBaseline, raise(t))

		runtimes, err := s.p.ListRuntimes(t.Context())
		require.NoError(t, err)
		require.Len(t, runtimes, 1)
		assert.Equal(t, components.FeatureLevelBaseline, runtimes[0].FeatureLevel)

		// Once the runtime's lease expires, it no longer counts
		err = s.p.AdvanceClock(15 * time.Second)
		require.NoError(t, err)
		healthCheck(t, a.HostID, components.FeatureLevelUnknown)
		assert.Equal(t, components.FeatureLevelTrustPQ, raise(t))

		// A runtime that unregisters stops counting right away, and unregistering recomputes the floor
		err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    "rt-new",
			Address:      "10.9.1.2:7000",
			TTL:          time.Minute,
			FeatureLevel: components.FeatureLevelPQ,
		})
		require.NoError(t, err)
		healthCheck(t, a.HostID, components.FeatureLevelPQ)
		err = s.p.UnregisterRuntime(t.Context(), "rt-new", "10.9.1.2:7000")
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelPQ, raise(t))
	})

	t.Run("a runtime below the floor can still renew its membership", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// The floor is only checked for hosts: a runtime below it refuses to start on its own
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelPQ))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelPQ, raise(t))
		err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    "rt-1",
			Address:      "10.9.1.1:7000",
			TTL:          time.Minute,
			FeatureLevel: components.FeatureLevelTrustPQ,
		})
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelPQ, raise(t))
	})

	t.Run("recomputes once a crashed host expires", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// The crashed host at level 1 stops sending health checks, while the other keeps going
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelBaseline))
		require.NoError(t, err)
		b, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", components.FeatureLevelPQ))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelBaseline, raise(t))

		// The health check deadline in tests is one minute
		for range 7 {
			err = s.p.AdvanceClock(10 * time.Second)
			require.NoError(t, err)
			healthCheck(t, b.HostID, components.FeatureLevelUnknown)
		}

		// The expired host no longer counts even before garbage collection removes its row
		assert.Equal(t, components.FeatureLevelPQ, raise(t))
	})

	t.Run("rows without a level count as level 1", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{
			Hosts: HostSpecCollection{
				{HostID: SpecHostH1, Address: "10.9.0.1:1000"},
				{HostID: SpecHostH2, Address: "10.9.0.2:1000", FeatureLevel: components.FeatureLevelPQ},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelBaseline, raise(t))

		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		levels := map[string]components.FeatureLevel{}
		for _, h := range hosts {
			levels[h.HostID] = h.FeatureLevel
		}
		assert.Equal(t, components.FeatureLevelBaseline, levels[SpecHostH1])
		assert.Equal(t, components.FeatureLevelPQ, levels[SpecHostH2])
	})

	legacy, ok := s.p.(LegacyReleaseWriter)
	if !ok {
		return
	}

	t.Run("a floor raised by hand from 1 to 3 locks out lower levels", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelTrustPQ))
		require.NoError(t, err)

		err = legacy.SetFeatureFloor(t.Context(), components.FeatureLevelPQ)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelPQ, raise(t))

		// The live host at level 2 can't reattach, and a new one at level 2 can't join
		req := leveledRegisterReq("10.9.0.1:1000", components.FeatureLevelTrustPQ)
		req.ExistingHostID = a.HostID
		_, err = s.p.RegisterHost(t.Context(), req)
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", components.FeatureLevelTrustPQ))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)

		// Level 3 is admitted
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", components.FeatureLevelPQ))
		require.NoError(t, err)
	})

	t.Run("fence triggers reject writes without a level from level 2", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// At level 1, releases without feature levels keep working
		err = legacy.InsertLegacyHost(t.Context(), SpecHostH1, "10.9.0.1:1000")
		require.NoError(t, err)
		err = legacy.TouchLegacyHost(t.Context(), SpecHostH1)
		require.NoError(t, err)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.1:7000", time.Minute)
		require.NoError(t, err)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.1:7000", time.Minute)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevelBaseline, raise(t))

		// From level 2, their inserts, health checks, and membership upserts are all rejected
		err = legacy.SetFeatureFloor(t.Context(), components.FeatureLevelTrustPQ)
		require.NoError(t, err)

		err = legacy.InsertLegacyHost(t.Context(), SpecHostH2, "10.9.0.2:1000")
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
		err = legacy.TouchLegacyHost(t.Context(), SpecHostH1)
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.1:7000", time.Minute)
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy-2", "10.9.1.2:7000", time.Minute)
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)

		// Writes from the current release carry a level and aren't affected
		res, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.3:1000", components.FeatureLevelPQ))
		require.NoError(t, err)
		healthCheck(t, res.HostID, components.FeatureLevelUnknown)
		err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    "rt-legacy",
			Address:      "10.9.1.1:7000",
			TTL:          time.Minute,
			FeatureLevel: components.FeatureLevelPQ,
		})
		require.NoError(t, err)
	})
}
