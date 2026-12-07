package comptesting

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
)

// maxHostsSetter is implemented by test providers that allow overriding MaxHosts at runtime
// It lets the shared suite exercise the host-limit enforcement without constructing new providers
type maxHostsSetter interface {
	SetMaxHosts(n int)
}

// clusterRegisterReq builds a minimal RegisterHostReq for the cluster-admission tests
func clusterRegisterReq(address string) components.RegisterHostReq {
	return components.RegisterHostReq{
		Address:    address,
		ActorTypes: []components.ActorHostType{{ActorType: "TestActor", IdleTimeout: time.Minute}},
	}
}

// TestClusterAdmission exercises the host limit and exclusive-access lease
func (s Suite) TestClusterAdmission(t *testing.T) {
	maxHosts, ok := s.p.(maxHostsSetter)
	if !ok {
		t.Skip("provider does not support setting MaxHosts in tests")
	}

	// Restore the default (unlimited) so later suite tests are unaffected
	t.Cleanup(func() {
		maxHosts.SetMaxHosts(0)
	})

	t.Run("enforces the host limit", func(t *testing.T) {
		require.NoError(t, s.p.Seed(t.Context(), Spec{}))
		maxHosts.SetMaxHosts(2)

		_, err := s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.1:1000"))
		require.NoError(t, err)
		_, err = s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.2:1000"))
		require.NoError(t, err)

		// The third host exceeds the limit
		_, err = s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.3:1000"))
		require.ErrorIs(t, err, components.ErrClusterFull)
	})

	t.Run("frees a slot when a host expires", func(t *testing.T) {
		require.NoError(t, s.p.Seed(t.Context(), Spec{}))
		maxHosts.SetMaxHosts(1)

		_, err := s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.1:1000"))
		require.NoError(t, err)

		_, err = s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.2:1000"))
		require.ErrorIs(t, err, components.ErrClusterFull)

		// Advance past the health check deadline so the first host is considered gone
		require.NoError(t, s.p.AdvanceClock(2*time.Minute))

		_, err = s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.2:1000"))
		require.NoError(t, err)
	})

	t.Run("rejects a mismatched limit and reclaims once empty", func(t *testing.T) {
		require.NoError(t, s.p.Seed(t.Context(), Spec{}))

		// The first host claims a limit of 1
		maxHosts.SetMaxHosts(1)
		_, err := s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.1:1000"))
		require.NoError(t, err)

		// A host configured with a different limit is rejected while the cluster is not empty
		maxHosts.SetMaxHosts(2)
		_, err = s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.2:1000"))
		require.ErrorIs(t, err, components.ErrMaxHostsMismatch)

		// Once the cluster is empty, the new limit can be claimed
		err = s.p.AdvanceClock(2 * time.Minute)
		require.NoError(t, err)
		_, err = s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.2:1000"))
		require.NoError(t, err)
	})

	t.Run("reattach fallback enforces host limit and limit agreement", func(t *testing.T) {
		err := s.p.Seed(t.Context(), Spec{})
		require.NoError(t, err)
		maxHosts.SetMaxHosts(1)

		res, err := s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.1:1000"))
		require.NoError(t, err)

		// A live reattach to the existing host ID succeeds at the limit
		reattachReq := clusterRegisterReq("10.0.0.1:1000")
		reattachReq.ExistingHostID = res.HostID
		reattachRes, err := s.p.RegisterHost(t.Context(), reattachReq)
		require.NoError(t, err)
		assert.True(t, reattachRes.Reattached)

		// A fallback reattach with an unknown or expired ExistingHostID must still enforce MaxHosts and limit agreement
		fallbackFull := clusterRegisterReq("10.0.0.2:1000")
		fallbackFull.ExistingHostID = "00000000-0000-7000-8000-000000000000"
		_, err = s.p.RegisterHost(t.Context(), fallbackFull)
		require.ErrorIs(t, err, components.ErrClusterFull)

		maxHosts.SetMaxHosts(2)
		_, err = s.p.RegisterHost(t.Context(), fallbackFull)
		require.ErrorIs(t, err, components.ErrMaxHostsMismatch)
	})

	t.Run("exclusive lease blocks registration and evicts hosts", func(t *testing.T) {
		require.NoError(t, s.p.Seed(t.Context(), Spec{}))
		maxHosts.SetMaxHosts(0)

		res, err := s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.1:1000"))
		require.NoError(t, err)

		_, err = s.p.AcquireExclusiveLease(t.Context(), "admin-1", 5*time.Minute)
		require.NoError(t, err)

		// New registrations are blocked
		_, err = s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.2:1000"))
		require.ErrorIs(t, err, components.ErrClusterLocked)

		// A retried health check must still fail under the lease so the existing host self-terminates
		_, err = s.p.UpdateActorHost(t.Context(), res.HostID, components.UpdateActorHostReq{UpdateLastHealthCheck: true, Retry: true})
		require.ErrorIs(t, err, components.ErrHostUnregistered)

		// Releasing re-opens the cluster
		err = s.p.ReleaseExclusiveLease(t.Context(), "admin-1")
		require.NoError(t, err)

		_, err = s.p.UpdateActorHost(t.Context(), res.HostID, components.UpdateActorHostReq{UpdateLastHealthCheck: true})
		require.NoError(t, err)

		_, err = s.p.RegisterHost(t.Context(), clusterRegisterReq("10.0.0.2:1000"))
		require.NoError(t, err)
	})

	t.Run("exclusive lease held by another owner", func(t *testing.T) {
		require.NoError(t, s.p.Seed(t.Context(), Spec{}))

		_, err := s.p.AcquireExclusiveLease(t.Context(), "admin-1", 5*time.Minute)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = s.p.ReleaseExclusiveLease(context.WithoutCancel(t.Context()), "admin-1")
		})

		_, err = s.p.AcquireExclusiveLease(t.Context(), "admin-2", 5*time.Minute)
		require.ErrorIs(t, err, components.ErrExclusiveHeld)

		// The same owner can re-acquire (idempotent)
		_, err = s.p.AcquireExclusiveLease(t.Context(), "admin-1", 5*time.Minute)
		require.NoError(t, err)
	})

	t.Run("exclusive lease expires without renewal", func(t *testing.T) {
		require.NoError(t, s.p.Seed(t.Context(), Spec{}))

		_, err := s.p.AcquireExclusiveLease(t.Context(), "admin-1", 2*time.Minute)
		require.NoError(t, err)

		// After the TTL passes, a different owner can take it
		require.NoError(t, s.p.AdvanceClock(3*time.Minute))
		_, err = s.p.AcquireExclusiveLease(t.Context(), "admin-2", 2*time.Minute)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = s.p.ReleaseExclusiveLease(context.WithoutCancel(t.Context()), "admin-2")
		})
	})

	t.Run("exclusive lease renew", func(t *testing.T) {
		require.NoError(t, s.p.Seed(t.Context(), Spec{}))

		_, err := s.p.AcquireExclusiveLease(t.Context(), "admin-1", 2*time.Minute)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = s.p.ReleaseExclusiveLease(context.WithoutCancel(t.Context()), "admin-1")
		})

		exp, err := s.p.RenewExclusiveLease(t.Context(), "admin-1", 2*time.Minute)
		require.NoError(t, err)
		assert.False(t, exp.IsZero())

		// A different owner cannot renew
		_, err = s.p.RenewExclusiveLease(t.Context(), "admin-2", 2*time.Minute)
		require.ErrorIs(t, err, components.ErrExclusiveHeld)
	})
}
