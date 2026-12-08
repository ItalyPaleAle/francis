package comptesting

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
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

	// healthCheck refreshes a host's health check, reporting a feature level when one is given, and returns the floor the health check reports
	healthCheck := func(t *testing.T, hostID string, level components.FeatureLevel) components.FeatureLevel {
		t.Helper()
		res, err := s.p.UpdateActorHost(t.Context(), hostID, components.UpdateActorHostReq{
			UpdateLastHealthCheck: true,
			FeatureLevel:          level,
			ReturnFeatureFloor:    true,
		})
		require.NoError(t, err)
		return res.FeatureFloor
	}

	// settle advances the clock by FeatureFloorSettleTime (shorter than the health check deadline so hosts stay live)
	settle := func(t *testing.T) {
		t.Helper()
		err := s.p.AdvanceClock(GetProviderConfig().FeatureFloorSettleTime)
		require.NoError(t, err)
	}

	// renewRuntime records or renews a runtime membership and returns the floor the registration reports
	renewRuntime := func(t *testing.T, runtimeID string, level components.FeatureLevel, ttl time.Duration) components.FeatureLevel {
		t.Helper()
		res, err := s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    runtimeID,
			Address:      "10.9.1.1:7000",
			TTL:          ttl,
			FeatureLevel: level,
		})
		require.NoError(t, err)
		return res.FeatureFloor
	}

	t.Run("starts at the baseline level 0 and an empty cluster leaves it unchanged", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		assert.Equal(t, components.FeatureLevel(0), raise(t))
	})

	t.Run("rises only once every live host reports the level", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A host at the baseline level holds the floor while a host at the TrustPQ level joins
		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", 0))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), a.FeatureFloor)
		b, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", featurelevels.TrustPQ()))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), b.FeatureFloor)
		assert.Equal(t, components.FeatureLevel(0), raise(t))

		// Once the first host reaches TrustPQ, all live hosts support it, but the raise waits for the settle time because the cluster had a level 0 host
		assert.Equal(t, components.FeatureLevel(0), healthCheck(t, a.HostID, featurelevels.TrustPQ()))
		settle(t)

		// The first health check after the settle time commits the raise
		assert.Equal(t, featurelevels.TrustPQ(), healthCheck(t, b.HostID, 0))

		// Hosts list their recorded level
		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 2)
		for _, h := range hosts {
			assert.Equal(t, featurelevels.TrustPQ(), h.FeatureLevel)
		}

		// Advancing to PQ also requires both hosts and a settle window
		assert.Equal(t, featurelevels.TrustPQ(), healthCheck(t, a.HostID, featurelevels.PQ()))
		assert.Equal(t, featurelevels.TrustPQ(), healthCheck(t, b.HostID, featurelevels.PQ()))
		settle(t)
		assert.Equal(t, featurelevels.PQ(), healthCheck(t, a.HostID, 0))
		assert.Equal(t, featurelevels.PQ(), raise(t))

		details, err := s.p.GetHostDetails(t.Context(), a.HostID)
		require.NoError(t, err)
		assert.Equal(t, featurelevels.PQ(), details.FeatureLevel)
	})

	t.Run("a health check without a level keeps the recorded one", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.PQ()))
		require.NoError(t, err)
		assert.Equal(t, featurelevels.PQ(), healthCheck(t, a.HostID, 0))

		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		assert.Equal(t, featurelevels.PQ(), hosts[0].FeatureLevel)
	})

	t.Run("a health check returns the floor only when asked", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.PQ()))
		require.NoError(t, err)
		require.Equal(t, featurelevels.PQ(), a.FeatureFloor)

		// Without ReturnFeatureFloor the floor isn't read
		res, err := s.p.UpdateActorHost(t.Context(), a.HostID, components.UpdateActorHostReq{UpdateLastHealthCheck: true})
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), res.FeatureFloor)

		// A retry that finds a fresh health check skips the write but still returns the floor
		res, err = s.p.UpdateActorHost(t.Context(), a.HostID, components.UpdateActorHostReq{UpdateLastHealthCheck: true, Retry: true, ReturnFeatureFloor: true})
		require.NoError(t, err)
		assert.Equal(t, featurelevels.PQ(), res.FeatureFloor)

		// Updates that aren't health checks never return it
		res, err = s.p.UpdateActorHost(t.Context(), a.HostID, components.UpdateActorHostReq{Draining: true, ReturnFeatureFloor: true})
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), res.FeatureFloor)
	})

	t.Run("records levels from newer releases", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A level this release doesn't know is recorded as reported and the floor follows it, so later releases can add levels without a migration
		newer := featurelevels.Latest() + 1
		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", newer))
		require.NoError(t, err)
		assert.Equal(t, newer, a.FeatureFloor)
		assert.Equal(t, newer, raise(t))

		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		assert.Equal(t, newer, hosts[0].FeatureLevel)

		// A member at the latest level this release knows is then below the floor
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", featurelevels.Latest()))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
	})

	t.Run("never decreases and rejects members below it", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.TrustPQ()))
		require.NoError(t, err)
		assert.Equal(t, featurelevels.TrustPQ(), a.FeatureFloor)

		// A member below the floor is rejected, and nothing is registered
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", 0))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		assert.Len(t, hosts, 1)

		// A negative level counts as the baseline level 0
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", -1))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)

		// Removing every member leaves the floor where it was
		err = s.p.UnregisterHost(t.Context(), a.HostID, components.UnregisterHostOpts{})
		require.NoError(t, err)
		assert.Equal(t, featurelevels.TrustPQ(), raise(t))
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", 0))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
	})

	t.Run("checks the level when reattaching", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.TrustPQ()))
		require.NoError(t, err)

		// A reattach at the same level succeeds and keeps the identity
		req := leveledRegisterReq("10.9.0.1:1000", featurelevels.TrustPQ())
		req.ExistingHostID = a.HostID
		res, err := s.p.RegisterHost(t.Context(), req)
		require.NoError(t, err)
		assert.True(t, res.Reattached)
		assert.Equal(t, featurelevels.TrustPQ(), res.FeatureFloor)

		// A reattach below the floor is rejected
		req.FeatureLevel = 0
		_, err = s.p.RegisterHost(t.Context(), req)
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)

		// A reattach at a higher level records it
		req.FeatureLevel = featurelevels.PQ()
		_, err = s.p.RegisterHost(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, featurelevels.PQ(), raise(t))
	})

	t.Run("counts runtime memberships until they expire", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A runtime at the baseline level holds the floor even though every host is at the TrustPQ level
		_, err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    "rt-legacy",
			Address:      "10.9.1.1:7000",
			TTL:          10 * time.Second,
			FeatureLevel: 0,
		})
		require.NoError(t, err)
		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.TrustPQ()))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), a.FeatureFloor)
		assert.Equal(t, components.FeatureLevel(0), raise(t))

		runtimes, err := s.p.ListRuntimes(t.Context())
		require.NoError(t, err)
		require.Len(t, runtimes, 1)
		assert.Equal(t, components.FeatureLevel(0), runtimes[0].FeatureLevel)

		// Once the runtime's lease expires, it no longer counts when the floor is recomputed, which starts the wait for the settle time
		err = s.p.AdvanceClock(15 * time.Second)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), healthCheck(t, a.HostID, 0), "a health check without a level change doesn't recompute the floor")
		assert.Equal(t, components.FeatureLevel(0), raise(t))
		settle(t)
		assert.Equal(t, featurelevels.TrustPQ(), raise(t))

		// A runtime that unregisters stops counting right away, and unregistering recomputes the floor
		_, err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    "rt-new",
			Address:      "10.9.1.2:7000",
			TTL:          time.Minute,
			FeatureLevel: featurelevels.PQ(),
		})
		require.NoError(t, err)
		healthCheck(t, a.HostID, featurelevels.PQ())
		err = s.p.UnregisterRuntime(t.Context(), "rt-new", "10.9.1.2:7000")
		require.NoError(t, err)
		settle(t)
		assert.Equal(t, featurelevels.PQ(), raise(t))
	})

	t.Run("a runtime below the floor can still renew its membership", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// The floor is only checked for hosts: a runtime below it refuses to start on its own
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.PQ()))
		require.NoError(t, err)
		assert.Equal(t, featurelevels.PQ(), raise(t))
		_, err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    "rt-1",
			Address:      "10.9.1.1:7000",
			TTL:          time.Minute,
			FeatureLevel: featurelevels.TrustPQ(),
		})
		require.NoError(t, err)
		assert.Equal(t, featurelevels.PQ(), raise(t))
	})

	t.Run("crashed members hold the floor until another member joins", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A host and a runtime at the baseline level crash: the host stops sending health checks and the runtime stops renewing its lease
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", 0))
		require.NoError(t, err)
		_, err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "rt-legacy", Address: "10.9.1.2:7000", TTL: 10 * time.Second})
		require.NoError(t, err)
		b, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", featurelevels.PQ()))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), b.FeatureFloor)

		// The health check deadline in tests is one minute
		// Health checks that don't change a level don't recompute the floor, so it stays where it was after both crashed members expired
		for range 7 {
			err = s.p.AdvanceClock(10 * time.Second)
			require.NoError(t, err)
			assert.Equal(t, components.FeatureLevel(0), healthCheck(t, b.HostID, 0))
		}

		// The next member to join recomputes the floor, which no longer counts the expired members, and the raise waits for the settle time
		c, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.3:1000", featurelevels.PQ()))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), c.FeatureFloor)
		settle(t)
		assert.Equal(t, featurelevels.PQ(), healthCheck(t, b.HostID, 0))
	})

	t.Run("reading the floor never recomputes it", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A runtime at the TrustPQ level holds the floor below the host's level, then crashes and its lease expires
		_, err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{RuntimeID: "rt-1", Address: "10.9.1.2:7000", TTL: 10 * time.Second, FeatureLevel: featurelevels.TrustPQ()})
		require.NoError(t, err)
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.PQ()))
		require.NoError(t, err)
		err = s.p.AdvanceClock(15 * time.Second)
		require.NoError(t, err)

		// Reading returns the stored floor, even though a recompute would now raise it
		floor, err := s.p.GetFeatureFloor(t.Context())
		require.NoError(t, err)
		assert.Equal(t, featurelevels.TrustPQ(), floor)
		floor, err = s.p.GetFeatureFloor(t.Context())
		require.NoError(t, err)
		assert.Equal(t, featurelevels.TrustPQ(), floor)

		// Once recomputed, the read returns the raised floor
		assert.Equal(t, featurelevels.PQ(), raise(t))
		floor, err = s.p.GetFeatureFloor(t.Context())
		require.NoError(t, err)
		assert.Equal(t, featurelevels.PQ(), floor)
	})

	t.Run("a runtime registration recomputes the floor only when the runtime joins or reports a higher level", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// The first member of an empty cluster raises the floor to its own level when it joins
		assert.Equal(t, featurelevels.TrustPQ(), renewRuntime(t, "rt-solo", featurelevels.TrustPQ(), time.Minute))
		err = s.p.UnregisterRuntime(t.Context(), "rt-solo", "10.9.1.1:7000")
		require.NoError(t, err)
		err = s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A host at the baseline level holds the floor when the runtime joins
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", 0))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), renewRuntime(t, "rt-1", featurelevels.TrustPQ(), 10*time.Minute))

		// Once the host crashes and expires, a plain renewal still returns the floor it read without recomputing it
		err = s.p.AdvanceClock(2 * time.Minute)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), renewRuntime(t, "rt-1", featurelevels.TrustPQ(), 10*time.Minute))

		// Reporting a higher level on renewal starts the settle window
		assert.Equal(t, components.FeatureLevel(0), renewRuntime(t, "rt-1", featurelevels.PQ(), 10*time.Minute))

		// Once settled, a plain renewal commits the raise
		settle(t)
		assert.Equal(t, featurelevels.PQ(), renewRuntime(t, "rt-1", featurelevels.PQ(), 10*time.Minute))
	})

	t.Run("a cluster without level-0 history advances immediately", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// Without any level 0 history, each step up applies immediately
		assert.Equal(t, featurelevels.TrustPQ(), renewRuntime(t, "rt-1", featurelevels.TrustPQ(), time.Minute))
		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.TrustPQ()))
		require.NoError(t, err)
		assert.Equal(t, featurelevels.TrustPQ(), a.FeatureFloor)
		assert.Equal(t, featurelevels.TrustPQ(), renewRuntime(t, "rt-1", featurelevels.PQ(), time.Minute))
		assert.Equal(t, featurelevels.PQ(), healthCheck(t, a.HostID, featurelevels.PQ()))
	})

	t.Run("after an outage, a level-0 member that reconnects within the settle time keeps the floor", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// Connect a level 0 host to the sole runtime replica
		old, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", 0))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), renewRuntime(t, "rt-1", 0, time.Minute))

		// Simulate a runtime restart longer than the health check deadline so the host registration expires
		err = s.p.UnregisterRuntime(t.Context(), "rt-1", "10.9.1.1:7000")
		require.NoError(t, err)
		err = s.p.AdvanceClock(70 * time.Second)
		require.NoError(t, err)

		// The upgraded runtime joins while the host appears dead, starting the settle timer instead of raising the floor immediately
		assert.Equal(t, components.FeatureLevel(0), renewRuntime(t, "rt-2", featurelevels.TrustPQ(), time.Minute))
		assert.Equal(t, components.FeatureLevel(0), raise(t))

		// Re-registering the level 0 host before the settle time expires cancels the pending raise
		req := leveledRegisterReq("10.9.0.1:1000", 0)
		req.ExistingHostID = old.HostID
		res, err := s.p.RegisterHost(t.Context(), req)
		require.NoError(t, err)
		assert.False(t, res.Reattached)
		assert.Equal(t, components.FeatureLevel(0), res.FeatureFloor)

		// The floor stays at level 0 once the settle time has passed
		settle(t)
		assert.Equal(t, components.FeatureLevel(0), healthCheck(t, res.HostID, 0))
		assert.Equal(t, components.FeatureLevel(0), renewRuntime(t, "rt-2", featurelevels.TrustPQ(), time.Minute))
		assert.Equal(t, components.FeatureLevel(0), raise(t))

		// Once the host is upgraded, the floor rises after the settle time
		assert.Equal(t, components.FeatureLevel(0), healthCheck(t, res.HostID, featurelevels.TrustPQ()))
		settle(t)
		assert.Equal(t, featurelevels.TrustPQ(), healthCheck(t, res.HostID, 0))
	})

	t.Run("rows without a level count as the baseline level 0", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{
			Hosts: HostSpecCollection{
				{HostID: SpecHostH1, Address: "10.9.0.1:1000"},
				{HostID: SpecHostH2, Address: "10.9.0.2:1000", FeatureLevel: featurelevels.PQ()},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), raise(t))

		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		levels := map[string]components.FeatureLevel{}
		for _, h := range hosts {
			levels[h.HostID] = h.FeatureLevel
		}
		assert.Equal(t, components.FeatureLevel(0), levels[SpecHostH1])
		assert.Equal(t, featurelevels.PQ(), levels[SpecHostH2])
	})

	legacy, ok := s.p.(LegacyReleaseWriter)
	if !ok {
		return
	}

	t.Run("a floor raised by hand to the PQ level locks out lower levels", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", featurelevels.TrustPQ()))
		require.NoError(t, err)

		err = legacy.SetFeatureFloor(t.Context(), featurelevels.PQ())
		require.NoError(t, err)
		assert.Equal(t, featurelevels.PQ(), raise(t))

		// The live host at the TrustPQ level can't reattach, and a new one at the TrustPQ level can't join
		req := leveledRegisterReq("10.9.0.1:1000", featurelevels.TrustPQ())
		req.ExistingHostID = a.HostID
		_, err = s.p.RegisterHost(t.Context(), req)
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", featurelevels.TrustPQ()))
		require.ErrorIs(t, err, components.ErrFeatureLevelBelowFloor)

		// The PQ level is admitted
		_, err = s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", featurelevels.PQ()))
		require.NoError(t, err)
	})

	t.Run("triggers reject writes without a level once the floor is above the baseline", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// At the baseline level, releases without feature levels keep working
		err = legacy.InsertLegacyHost(t.Context(), SpecHostH1, "10.9.0.1:1000")
		require.NoError(t, err)
		err = legacy.TouchLegacyHost(t.Context(), SpecHostH1)
		require.NoError(t, err)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.1:7000", time.Minute)
		require.NoError(t, err)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.1:7000", time.Minute)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), raise(t))

		// Above the baseline level, their inserts, health checks, and membership upserts are all rejected
		err = legacy.SetFeatureFloor(t.Context(), featurelevels.TrustPQ())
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
		res, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.3:1000", featurelevels.PQ()))
		require.NoError(t, err)
		healthCheck(t, res.HostID, 0)
		_, err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:    "rt-legacy",
			Address:      "10.9.1.1:7000",
			TTL:          time.Minute,
			FeatureLevel: featurelevels.PQ(),
		})
		require.NoError(t, err)
	})

	t.Run("clean shutdowns from older releases and failed post-write recomputations advance on the next check", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A legacy host and legacy runtime are running when an upgraded host and upgraded runtime join
		err = legacy.InsertLegacyHost(t.Context(), SpecHostH1, "10.9.0.1:1000")
		require.NoError(t, err)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.9:7000", 10*time.Minute)
		require.NoError(t, err)

		upgradedHost, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", featurelevels.TrustPQ()))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), upgradedHost.FeatureFloor)
		assert.Equal(t, components.FeatureLevel(0), renewRuntime(t, "rt-upgraded", featurelevels.TrustPQ(), 10*time.Minute))

		// The legacy host shuts down cleanly (deleting only its row): the legacy runtime still holds the floor, and the dirty flag is cleared once checked
		err = legacy.DeleteLegacyHost(t.Context(), SpecHostH1)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), healthCheck(t, upgradedHost.HostID, 0))

		// Once the legacy runtime also deletes its row on shutdown, the next plain runtime renewal recomputes the floor, and the raise waits for the settle time
		err = legacy.DeleteLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.9:7000")
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), renewRuntime(t, "rt-upgraded", featurelevels.TrustPQ(), 10*time.Minute))
		settle(t)
		assert.Equal(t, featurelevels.TrustPQ(), healthCheck(t, upgradedHost.HostID, 0))

		// If RaiseFeatureFloor fails after a level-changing write (simulated here with an already-canceled context on UnregisterHost), a later plain health check retries the recompute
		err = s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)
		blocker, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.1:1000", 0))
		require.NoError(t, err)
		survivor, err := s.p.RegisterHost(t.Context(), leveledRegisterReq("10.9.0.2:1000", featurelevels.PQ()))
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), survivor.FeatureFloor)

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = s.p.RaiseFeatureFloor(canceledCtx)
		require.Error(t, err)

		// Delete the blocker via the legacy path so only the failed RaiseFeatureFloor retry flag triggers the recompute on the next plain health check
		// That recompute starts the wait for the settle time, and the first health check after it commits the raise
		err = legacy.DeleteLegacyHost(t.Context(), blocker.HostID)
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), healthCheck(t, survivor.HostID, 0))
		settle(t)
		assert.Equal(t, featurelevels.PQ(), healthCheck(t, survivor.HostID, 0))
	})
}
