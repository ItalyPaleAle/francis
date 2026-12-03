package comptesting

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
)

// cryptoRegisterReq builds a RegisterHostReq at the given crypto level
func cryptoRegisterReq(address string, level components.CryptoLevel) components.RegisterHostReq {
	return components.RegisterHostReq{
		Address:     address,
		ActorTypes:  []components.ActorHostType{{ActorType: "TestActor", IdleTimeout: time.Minute}},
		CryptoLevel: level,
	}
}

// TestCryptoFloor exercises the cluster crypto floor: how it rises, that it never falls, and how it gates admission
func (s Suite) TestCryptoFloor(t *testing.T) {
	// raise recomputes the floor and returns it
	raise := func(t *testing.T) components.CryptoLevel {
		t.Helper()
		floor, err := s.p.RaiseCryptoFloor(t.Context())
		require.NoError(t, err)
		return floor
	}

	// healthCheck refreshes a host's health check, reporting a crypto level when one is given
	healthCheck := func(t *testing.T, hostID string, level components.CryptoLevel) {
		t.Helper()
		err := s.p.UpdateActorHost(t.Context(), hostID, components.UpdateActorHostReq{
			UpdateLastHealthCheck: true,
			CryptoLevel:           level,
		})
		require.NoError(t, err)
	}

	t.Run("starts at level 1 and an empty cluster leaves it unchanged", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		assert.Equal(t, components.CryptoLevelLegacy, raise(t))
	})

	t.Run("rises only once every live host reports the level", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A host at level 1 holds the floor while a host at level 2 joins
		a, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelLegacy))
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelLegacy, a.CryptoFloor)
		b, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.2:1000", components.CryptoLevelTrustPQ))
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelLegacy, b.CryptoFloor)
		assert.Equal(t, components.CryptoLevelLegacy, raise(t))

		// Once the first host reports level 2 with its health check, the floor follows
		healthCheck(t, a.HostID, components.CryptoLevelTrustPQ)
		assert.Equal(t, components.CryptoLevelTrustPQ, raise(t))

		// Hosts list their recorded level
		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 2)
		for _, h := range hosts {
			assert.Equal(t, components.CryptoLevelTrustPQ, h.CryptoLevel)
		}

		// Level 3 needs both hosts too
		healthCheck(t, a.HostID, components.CryptoLevelPQ)
		assert.Equal(t, components.CryptoLevelTrustPQ, raise(t))
		healthCheck(t, b.HostID, components.CryptoLevelPQ)
		assert.Equal(t, components.CryptoLevelPQ, raise(t))

		details, err := s.p.GetHostDetails(t.Context(), a.HostID)
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelPQ, details.CryptoLevel)
	})

	t.Run("a health check without a level keeps the recorded one", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelPQ))
		require.NoError(t, err)
		healthCheck(t, a.HostID, components.CryptoLevelUnknown)

		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		assert.Equal(t, components.CryptoLevelPQ, hosts[0].CryptoLevel)
	})

	t.Run("never decreases and rejects members below it", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelTrustPQ))
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelTrustPQ, a.CryptoFloor)

		// A member below the floor is rejected, and nothing is registered
		_, err = s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.2:1000", components.CryptoLevelLegacy))
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)
		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		assert.Len(t, hosts, 1)

		// A zero level counts as level 1
		_, err = s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.2:1000", components.CryptoLevelUnknown))
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)

		// Removing every member leaves the floor where it was
		err = s.p.UnregisterHost(t.Context(), a.HostID, components.UnregisterHostOpts{})
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelTrustPQ, raise(t))
		_, err = s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.2:1000", components.CryptoLevelLegacy))
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)
	})

	t.Run("checks the level when reattaching", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelTrustPQ))
		require.NoError(t, err)

		// A reattach at the same level succeeds and keeps the identity
		req := cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelTrustPQ)
		req.ExistingHostID = a.HostID
		res, err := s.p.RegisterHost(t.Context(), req)
		require.NoError(t, err)
		assert.True(t, res.Reattached)
		assert.Equal(t, components.CryptoLevelTrustPQ, res.CryptoFloor)

		// A reattach below the floor is rejected
		req.CryptoLevel = components.CryptoLevelLegacy
		_, err = s.p.RegisterHost(t.Context(), req)
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)

		// A reattach at a higher level records it
		req.CryptoLevel = components.CryptoLevelPQ
		_, err = s.p.RegisterHost(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelPQ, raise(t))
	})

	t.Run("counts runtime memberships until they expire", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// A runtime at level 1 holds the floor even though every host is at level 2
		err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:   "rt-legacy",
			Address:     "10.9.1.1:7000",
			TTL:         10 * time.Second,
			CryptoLevel: components.CryptoLevelLegacy,
		})
		require.NoError(t, err)
		a, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelTrustPQ))
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelLegacy, a.CryptoFloor)
		assert.Equal(t, components.CryptoLevelLegacy, raise(t))

		runtimes, err := s.p.ListRuntimes(t.Context())
		require.NoError(t, err)
		require.Len(t, runtimes, 1)
		assert.Equal(t, components.CryptoLevelLegacy, runtimes[0].CryptoLevel)

		// Once the runtime's lease expires, it no longer counts
		err = s.p.AdvanceClock(15 * time.Second)
		require.NoError(t, err)
		healthCheck(t, a.HostID, components.CryptoLevelUnknown)
		assert.Equal(t, components.CryptoLevelTrustPQ, raise(t))

		// A runtime that unregisters stops counting right away, and unregistering recomputes the floor
		err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:   "rt-new",
			Address:     "10.9.1.2:7000",
			TTL:         time.Minute,
			CryptoLevel: components.CryptoLevelPQ,
		})
		require.NoError(t, err)
		healthCheck(t, a.HostID, components.CryptoLevelPQ)
		err = s.p.UnregisterRuntime(t.Context(), "rt-new", "10.9.1.2:7000")
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelPQ, raise(t))
	})

	t.Run("a runtime below the floor can still renew its membership", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// The floor is only checked for hosts: a runtime below it refuses to start on its own
		_, err = s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelPQ))
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelPQ, raise(t))
		err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:   "rt-1",
			Address:     "10.9.1.1:7000",
			TTL:         time.Minute,
			CryptoLevel: components.CryptoLevelTrustPQ,
		})
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelPQ, raise(t))
	})

	t.Run("recomputes once a crashed host expires", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// The crashed host at level 1 stops sending health checks, while the other keeps going
		_, err = s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelLegacy))
		require.NoError(t, err)
		b, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.2:1000", components.CryptoLevelPQ))
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelLegacy, raise(t))

		// The health check deadline in tests is one minute
		for range 7 {
			err = s.p.AdvanceClock(10 * time.Second)
			require.NoError(t, err)
			healthCheck(t, b.HostID, components.CryptoLevelUnknown)
		}

		// The expired host no longer counts even before garbage collection removes its row
		assert.Equal(t, components.CryptoLevelPQ, raise(t))
	})

	t.Run("rows without a level count as level 1", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{
			Hosts: HostSpecCollection{
				{HostID: SpecHostH1, Address: "10.9.0.1:1000"},
				{HostID: SpecHostH2, Address: "10.9.0.2:1000", CryptoLevel: components.CryptoLevelPQ},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelLegacy, raise(t))

		hosts, err := s.p.ListHosts(t.Context())
		require.NoError(t, err)
		levels := map[string]components.CryptoLevel{}
		for _, h := range hosts {
			levels[h.HostID] = h.CryptoLevel
		}
		assert.Equal(t, components.CryptoLevelLegacy, levels[SpecHostH1])
		assert.Equal(t, components.CryptoLevelPQ, levels[SpecHostH2])
	})

	legacy, ok := s.p.(LegacyCryptoWriter)
	if !ok {
		return
	}

	t.Run("a floor raised by hand from 1 to 3 locks out lower levels", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		a, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelTrustPQ))
		require.NoError(t, err)

		err = legacy.SetCryptoFloor(t.Context(), components.CryptoLevelPQ)
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelPQ, raise(t))

		// The live host at level 2 can't reattach, and a new one at level 2 can't join
		req := cryptoRegisterReq("10.9.0.1:1000", components.CryptoLevelTrustPQ)
		req.ExistingHostID = a.HostID
		_, err = s.p.RegisterHost(t.Context(), req)
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)
		_, err = s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.2:1000", components.CryptoLevelTrustPQ))
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)

		// Level 3 is admitted
		_, err = s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.2:1000", components.CryptoLevelPQ))
		require.NoError(t, err)
	})

	t.Run("fence triggers reject writes without a level from level 2", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)

		// At level 1, releases without crypto levels keep working
		err = legacy.InsertLegacyHost(t.Context(), SpecHostH1, "10.9.0.1:1000")
		require.NoError(t, err)
		err = legacy.TouchLegacyHost(t.Context(), SpecHostH1)
		require.NoError(t, err)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.1:7000", time.Minute)
		require.NoError(t, err)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.1:7000", time.Minute)
		require.NoError(t, err)
		assert.Equal(t, components.CryptoLevelLegacy, raise(t))

		// From level 2, their inserts, health checks, and membership upserts are all rejected
		err = legacy.SetCryptoFloor(t.Context(), components.CryptoLevelTrustPQ)
		require.NoError(t, err)

		err = legacy.InsertLegacyHost(t.Context(), SpecHostH2, "10.9.0.2:1000")
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)
		err = legacy.TouchLegacyHost(t.Context(), SpecHostH1)
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy", "10.9.1.1:7000", time.Minute)
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)
		err = legacy.UpsertLegacyRuntime(t.Context(), "rt-legacy-2", "10.9.1.2:7000", time.Minute)
		require.ErrorIs(t, err, components.ErrCryptoLevelBelowFloor)

		// Writes from the current release carry a level and aren't affected
		res, err := s.p.RegisterHost(t.Context(), cryptoRegisterReq("10.9.0.3:1000", components.CryptoLevelPQ))
		require.NoError(t, err)
		healthCheck(t, res.HostID, components.CryptoLevelUnknown)
		err = s.p.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
			RuntimeID:   "rt-legacy",
			Address:     "10.9.1.1:7000",
			TTL:         time.Minute,
			CryptoLevel: components.CryptoLevelPQ,
		})
		require.NoError(t, err)
	})
}
