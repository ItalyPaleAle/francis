package runtime

import (
	"context"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/italypaleale/go-kit/ttlcache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/featurelevel"
	components_mocks "github.com/italypaleale/francis/internal/mocks/components"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/protocol"
)

func TestHandleRenewCert(t *testing.T) {
	rt, prov := newTestRuntime(t)
	hostID := registerTestHost(t, prov, "10.0.0.30:1", "T")

	// renew sends a renewal at the given envelope version on a session of the session's version
	renew := func(t *testing.T, sessionVersion uint16, version uint16, key []byte) *protocol.Envelope {
		t.Helper()
		c := &hostConn{hostID: hostID, sessionID: "s1", protocolVersion: sessionVersion}
		env, err := protocol.NewRequest(protocol.KindRenewCert, protocol.RenewCertRequest{WorkloadPubKey: key})
		require.NoError(t, err)
		env.ProtocolVersion = version
		env.HostID = c.hostID
		env.SessionID = c.sessionID
		return rt.dispatch(t.Context(), c, env)
	}

	// requireIssued checks that a renewal issued a certificate of the given algorithm for this host, chaining to that algorithm's root
	requireIssued := func(t *testing.T, resp *protocol.Envelope, alg ca.Algorithm) protocol.RenewCertResponse {
		t.Helper()
		require.Equal(t, protocol.KindRenewCertResponse, resp.Kind)

		var out protocol.RenewCertResponse
		err := resp.DecodePayload(&out)
		require.NoError(t, err)
		require.NotEmpty(t, out.WorkloadCertDER)
		require.NotEmpty(t, out.CABundlePEM)

		leaf, err := x509.ParseCertificate(out.WorkloadCertDER)
		require.NoError(t, err)
		got, err := ca.CertAlgorithm(leaf)
		require.NoError(t, err)
		assert.Equal(t, alg, got)
		pool, err := ca.PoolFromPEM(out.CABundlePEM)
		require.NoError(t, err)
		_, err = leaf.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
		require.NoError(t, err)
		id, err := ca.SPIFFEIDFromCert(leaf)
		require.NoError(t, err)
		assert.Equal(t, "/host/"+hostID, id.Path)
		return out
	}

	edPub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pqKey, err := mldsa.GenerateKey(mldsa.MLDSA87())
	require.NoError(t, err)
	spki, err := ca.MarshalWorkloadKey(pqKey.PublicKey())
	require.NoError(t, err)

	t.Run("a v1 session renews an Ed25519 key and gets both bundles", func(t *testing.T) {
		out := requireIssued(t, renew(t, protocol.ProtocolVersionV1, protocol.ProtocolVersionV1, edPub), ca.AlgorithmEd25519)
		assert.NotEmpty(t, out.PQCABundlePEM)
		assert.Equal(t, 0, out.FeatureFloor)
	})

	t.Run("a v2 session renews an ML-DSA-87 key", func(t *testing.T) {
		out := requireIssued(t, renew(t, protocol.ProtocolVersionV2, protocol.ProtocolVersionV2, spki), ca.AlgorithmMLDSA87)
		assert.NotEmpty(t, out.LegacyCABundlePEM)
		assert.False(t, out.RetireLegacy)
	})

	t.Run("keys must match the session's version", func(t *testing.T) {
		requireError(t, renew(t, protocol.ProtocolVersionV1, protocol.ProtocolVersionV1, spki), protocol.ErrCodeBadRequest)
		requireError(t, renew(t, protocol.ProtocolVersionV2, protocol.ProtocolVersionV2, edPub), protocol.ErrCodeBadRequest)
		requireError(t, renew(t, protocol.ProtocolVersionV2, protocol.ProtocolVersionV1, edPub), protocol.ErrCodeProtocolVersion)
	})

	t.Run("a conversion renewal needs the TrustPQ floor", func(t *testing.T) {
		requireError(t, renew(t, protocol.ProtocolVersionV1, protocol.ProtocolVersionV2, spki), protocol.ErrCodeProtocolVersion)

		rt.floor.Observe(featurelevels.TrustPQ())
		requireIssued(t, renew(t, protocol.ProtocolVersionV1, protocol.ProtocolVersionV2, spki), ca.AlgorithmMLDSA87)
	})

	t.Run("rejects other ML-DSA parameter sets", func(t *testing.T) {
		k65, err := mldsa.GenerateKey(mldsa.MLDSA65())
		require.NoError(t, err)
		spki65, err := x509.MarshalPKIXPublicKey(k65.Public())
		require.NoError(t, err)
		requireError(t, renew(t, protocol.ProtocolVersionV2, protocol.ProtocolVersionV2, spki65), protocol.ErrCodeBadRequest)
	})

	t.Run("rejects a request missing the public key", func(t *testing.T) {
		requireError(t, renew(t, protocol.ProtocolVersionV2, protocol.ProtocolVersionV2, nil), protocol.ErrCodeBadRequest)
	})

	t.Run("bundles retire Ed25519 at the PQ floor", func(t *testing.T) {
		rt.floor.Observe(featurelevels.PQ())
		out := requireIssued(t, renew(t, protocol.ProtocolVersionV2, protocol.ProtocolVersionV2, spki), ca.AlgorithmMLDSA87)
		assert.Empty(t, out.LegacyCABundlePEM)
		assert.True(t, out.RetireLegacy)
		assert.Equal(t, int(featurelevels.PQ()), out.FeatureFloor)
	})
}

// testRuntimePSK derives the test cluster CA, and testHostPSK is the host bootstrap key the test runtimes accept
var (
	testRuntimePSK = []byte("runtime-test-psk-0123456789abcdef")
	testHostPSK    = []byte("host-test-psk-0123456789abcdefgh")
)

// baseRuntimeOpts are the options every test runtime needs: a runtime PSK for the CA and a host bootstrap method
func baseRuntimeOpts() []RuntimeOption {
	return []RuntimeOption{
		WithRuntimePSKs(testRuntimePSK),
		WithHostBootstrapPSK(testHostPSK),
	}
}

// newTestRuntime returns a Runtime backed by an in-memory provider, ready for dispatch-level tests
func newTestRuntime(t *testing.T, opts ...RuntimeOption) (*Runtime, *standalone.StandaloneMemory) {
	t.Helper()

	prov, err := standalone.NewStandaloneMemory(slog.New(slog.DiscardHandler), standalone.StandaloneMemoryOptions{}, components.ProviderConfig{
		HostHealthCheckDeadline:   20 * time.Second,
		AlarmsLeaseDuration:       20 * time.Second,
		AlarmsFetchAheadInterval:  2500 * time.Millisecond,
		AlarmsFetchAheadBatchSize: 25,
	})
	require.NoError(t, err)

	all := append([]RuntimeOption{WithBind("127.0.0.1:0")}, baseRuntimeOpts()...)
	all = append(all, opts...)
	rt, err := NewRuntime(prov, all...)
	require.NoError(t, err)
	require.NoError(t, prov.Init(t.Context()))

	return rt, prov
}

// registerTestHost registers a host with the provider and returns its ID
func registerTestHost(t *testing.T, prov *standalone.StandaloneMemory, address string, actorTypes ...string) string {
	t.Helper()

	ats := make([]components.ActorHostType, len(actorTypes))
	for i, at := range actorTypes {
		ats[i] = components.ActorHostType{ActorType: at, IdleTimeout: time.Minute}
	}
	res, err := prov.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:    address,
		ActorTypes: ats,
		SessionID:  "s1",
	})
	require.NoError(t, err)
	return res.HostID
}

// dispatchReq encodes a request and runs it through the runtime dispatcher
func dispatchReq(t *testing.T, rt *Runtime, c *hostConn, kind string, payload any) *protocol.Envelope {
	t.Helper()

	env, err := protocol.NewRequest(kind, payload)
	require.NoError(t, err)
	env.HostID = c.hostID
	env.SessionID = c.sessionID
	return rt.dispatch(t.Context(), c, env)
}

// requireError asserts the response is a protocol error with the given code
func requireError(t *testing.T, resp *protocol.Envelope, code protocol.ErrorCode) {
	t.Helper()

	perr, ok := resp.AsError()
	require.True(t, ok, "expected an error response, got kind %q", resp.Kind)
	assert.Equal(t, code, perr.Code)
}

func TestHandlerDoesNotLeakProviderErrorDetail(t *testing.T) {
	// Verifies that an internal provider failure is reported to the client with a generic message, not the raw error
	provider := components_mocks.NewMockActorProvider(t)

	// A provider error whose detail must never reach the client
	secret := errors.New("dial tcp 10.0.0.5:5432: connect with user=admin password=hunter2")
	provider.EXPECT().
		SetState(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(secret)

	rt, err := NewRuntime(provider, append([]RuntimeOption{WithBind("127.0.0.1:0")}, baseRuntimeOpts()...)...)
	require.NoError(t, err)

	c := &hostConn{
		hostID:    "h1",
		sessionID: "s1",
	}
	req, err := protocol.NewRequest(protocol.KindSetState, protocol.SetStateRequest{
		ActorType: "T",
		ActorID:   "a1",
		Data:      []byte("data"),
	})
	require.NoError(t, err)

	resp := rt.handleSetState(t.Context(), c, req)

	perr, ok := resp.AsError()
	require.True(t, ok)
	assert.Equal(t, protocol.ErrCodeInternal, perr.Code)
	assert.Equal(t, "failed to set state", perr.Message, "the client message must be generic")
	assert.NotContains(t, perr.Message, "password", "the provider error detail must not be echoed to the client")
	assert.NotContains(t, perr.Message, "10.0.0.5", "the provider error detail must not be echoed to the client")
}

func TestHandleHealthCheck(t *testing.T) {
	rt, prov := newTestRuntime(t)
	hostID := registerTestHost(t, prov, "10.0.0.1:1", "T")

	t.Run("persists health for a registered host", func(t *testing.T) {
		c := &hostConn{hostID: hostID, sessionID: "s1"}
		resp := dispatchReq(t, rt, c, protocol.KindHealthCheck, protocol.HealthCheckRequest{})
		assert.Equal(t, protocol.KindHealthCheckResponse, resp.Kind)
	})

	t.Run("forwards retry state to the provider", func(t *testing.T) {
		provider := components_mocks.NewMockActorProvider(t)
		provider.EXPECT().
			UpdateActorHost(mock.Anything, "h1", components.UpdateActorHostReq{
				UpdateLastHealthCheck: true,
				Retry:                 true,
				SessionID:             "s1",
				ReturnFeatureFloor:    true,
			}).
			Return(components.UpdateActorHostRes{}, nil).
			Once()

		retryRuntime, err := NewRuntime(provider, append([]RuntimeOption{WithBind("127.0.0.1:0")}, baseRuntimeOpts()...)...)
		require.NoError(t, err)
		c := &hostConn{hostID: "h1", sessionID: "s1"}
		resp := dispatchReq(t, retryRuntime, c, protocol.KindHealthCheck, protocol.HealthCheckRequest{Retry: true})
		assert.Equal(t, protocol.KindHealthCheckResponse, resp.Kind)
	})

	t.Run("reports unregistered for an unknown host", func(t *testing.T) {
		c := &hostConn{hostID: "00000000-0000-4000-8000-000000000000", sessionID: "s1"}
		resp := dispatchReq(t, rt, c, protocol.KindHealthCheck, protocol.HealthCheckRequest{})
		requireError(t, resp, protocol.ErrCodeHostUnregistered)
	})

	t.Run("updates supported actor types when provided", func(t *testing.T) {
		c := &hostConn{hostID: hostID, sessionID: "s1"}
		resp := dispatchReq(t, rt, c, protocol.KindHealthCheck, protocol.HealthCheckRequest{
			ActorTypes: []protocol.ActorHostType{{ActorType: "T2", IdleTimeoutMs: 60000}},
		})
		assert.Equal(t, protocol.KindHealthCheckResponse, resp.Kind)
		stored := c.actorTypes.Load()
		require.NotNil(t, stored)
		assert.Equal(t, []protocol.ActorHostType{
			{ActorType: "T2", IdleTimeoutMs: 60000},
		}, *stored)
	})

	t.Run("sends the host's level only when it changed and reads the floor until the runtime is at the latest level", func(t *testing.T) {
		provider := components_mocks.NewMockActorProvider(t)
		mockRuntime, err := NewRuntime(provider, append([]RuntimeOption{WithBind("127.0.0.1:0")}, baseRuntimeOpts()...)...)
		require.NoError(t, err)
		c := &hostConn{hostID: "h1", sessionID: "s1", protocolVersion: protocol.ProtocolVersionV2}
		c.setFeatureLevel(featurelevels.TrustPQ())

		// A host still at the level it registered with doesn't send it, and a runtime below the latest level asks for the floor
		provider.EXPECT().
			UpdateActorHost(mock.Anything, "h1", components.UpdateActorHostReq{UpdateLastHealthCheck: true, SessionID: "s1", ReturnFeatureFloor: true}).
			Return(components.UpdateActorHostRes{FeatureFloor: featurelevels.TrustPQ()}, nil).
			Once()
		resp := dispatchReq(t, mockRuntime, c, protocol.KindHealthCheck, protocol.HealthCheckRequest{FeatureLevel: int(featurelevels.TrustPQ())})
		assert.Equal(t, protocol.KindHealthCheckResponse, resp.Kind)

		// A changed level is sent, and the session remembers it
		provider.EXPECT().
			UpdateActorHost(mock.Anything, "h1", components.UpdateActorHostReq{UpdateLastHealthCheck: true, SessionID: "s1", FeatureLevel: featurelevels.PQ(), ReturnFeatureFloor: true}).
			Return(components.UpdateActorHostRes{FeatureFloor: featurelevels.TrustPQ()}, nil).
			Once()
		resp = dispatchReq(t, mockRuntime, c, protocol.KindHealthCheck, protocol.HealthCheckRequest{FeatureLevel: int(featurelevels.PQ())})
		assert.Equal(t, protocol.KindHealthCheckResponse, resp.Kind)
		assert.Equal(t, featurelevels.PQ(), c.featureLevel())

		// Once the runtime follows the latest level, it stops asking for the floor and tells the host the one it follows
		mockRuntime.floor.Observe(featurelevels.Latest())
		provider.EXPECT().
			UpdateActorHost(mock.Anything, "h1", components.UpdateActorHostReq{UpdateLastHealthCheck: true, SessionID: "s1"}).
			Return(components.UpdateActorHostRes{}, nil).
			Once()
		resp = dispatchReq(t, mockRuntime, c, protocol.KindHealthCheck, protocol.HealthCheckRequest{FeatureLevel: int(featurelevels.PQ())})
		require.Equal(t, protocol.KindHealthCheckResponse, resp.Kind)
		var out protocol.HealthCheckResponse
		err = resp.DecodePayload(&out)
		require.NoError(t, err)
		assert.Equal(t, int(featurelevels.Latest()), out.FeatureFloor)
	})
}

func TestReportFeatureFloor(t *testing.T) {
	rt, _ := newTestRuntime(t, WithForceLegacyCrypto(false))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- rt.runFeatureFloor(ctx)
	}()

	// The loop applies the highest floor reported, and a lower report afterwards changes nothing
	rt.reportFeatureFloor(featurelevels.TrustPQ())
	rt.reportFeatureFloor(0)
	assert.Eventually(t, func() bool {
		return rt.floor.Get() == featurelevels.TrustPQ()
	}, time.Second, 10*time.Millisecond)

	// A floor above what this release supports stops the runtime
	rt.reportFeatureFloor(featurelevels.Latest() + 1)
	select {
	case err := <-done:
		require.ErrorIs(t, err, featurelevel.ErrAboveReachable)
	case <-time.After(time.Second):
		t.Fatal("the feature floor loop did not stop")
	}
	assert.Equal(t, featurelevels.TrustPQ(), rt.floor.Get())
}

func TestHandleLookupActor(t *testing.T) {
	rt, prov := newTestRuntime(t)
	hostID := registerTestHost(t, prov, "10.0.0.2:1", "T")
	c := &hostConn{hostID: hostID, sessionID: "s1"}

	t.Run("resolves placement for a supported actor type", func(t *testing.T) {
		resp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1"})
		require.Equal(t, protocol.KindLookupActorResponse, resp.Kind)

		var out protocol.LookupActorResponse
		require.NoError(t, resp.DecodePayload(&out))
		assert.Equal(t, hostID, out.HostID)
		assert.Equal(t, "10.0.0.2:1", out.Address)
	})

	t.Run("returns no host for an unsupported actor type", func(t *testing.T) {
		resp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "Unsupported", ActorID: "a1"})
		requireError(t, resp, protocol.ErrCodeNoHost)
	})

	t.Run("active-only lookup for an inactive actor is not active and not retryable", func(t *testing.T) {
		resp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "never-activated", ActiveOnly: true})
		perr, ok := resp.AsError()
		require.True(t, ok)
		assert.Equal(t, protocol.ErrCodeActorNotActive, perr.Code)
		assert.False(t, perr.Retryable())
	})

	t.Run("missing actor identity is a bad request", func(t *testing.T) {
		resp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T"})
		requireError(t, resp, protocol.ErrCodeBadRequest)
	})
}

func TestHandleLookupActorCache(t *testing.T) {
	rt, prov := newTestRuntime(t)
	rt.placementCache = ttlcache.NewCache[string, *cachedPlacement](&ttlcache.CacheOptions{MaxTTL: rt.placementCacheTTL()})
	defer rt.placementCache.Stop()

	hostID := registerTestHost(t, prov, "10.0.0.3:1", "T")
	c := &hostConn{hostID: hostID, sessionID: "s1"}

	// First lookup allocates and caches the placement
	resp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1"})
	require.Equal(t, protocol.KindLookupActorResponse, resp.Kind)

	// Remove the host from the provider
	// The cache should still serve the prior placement
	err := prov.UnregisterHost(t.Context(), hostID, components.UnregisterHostOpts{})
	require.NoError(t, err)

	cachedResp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1"})
	require.Equal(t, protocol.KindLookupActorResponse, cachedResp.Kind)
	var out protocol.LookupActorResponse
	require.NoError(t, cachedResp.DecodePayload(&out))
	assert.Equal(t, hostID, out.HostID, "cache should serve the prior placement")

	// SkipCache bypasses the cache and hits the provider, which no longer has a host
	freshResp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1", SkipCache: true})
	requireError(t, freshResp, protocol.ErrCodeNoHost)
}

func TestHandleLookupActorSkipCacheRefreshesCache(t *testing.T) {
	rt, prov := newTestRuntime(t)
	rt.placementCache = ttlcache.NewCache[string, *cachedPlacement](&ttlcache.CacheOptions{MaxTTL: rt.placementCacheTTL()})
	defer rt.placementCache.Stop()

	hostID := registerTestHost(t, prov, "10.0.0.9:1", "T")
	c := &hostConn{hostID: hostID, sessionID: "s1"}

	// A SkipCache lookup bypasses the (empty) cache but must still populate it with the fresh placement
	skipResp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1", SkipCache: true})
	require.Equal(t, protocol.KindLookupActorResponse, skipResp.Kind)

	// Remove the host from the provider
	// A subsequent cached lookup should still serve the entry written above
	require.NoError(t, prov.UnregisterHost(t.Context(), hostID, components.UnregisterHostOpts{}))

	cachedResp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1"})
	require.Equal(t, protocol.KindLookupActorResponse, cachedResp.Kind)
	var out protocol.LookupActorResponse
	require.NoError(t, cachedResp.DecodePayload(&out))
	assert.Equal(t, hostID, out.HostID, "SkipCache lookup should have refreshed the cache")
}

func TestHandleLookupActorDrainingHost(t *testing.T) {
	rt, prov := newTestRuntime(t)
	hostID := registerTestHost(t, prov, "10.0.0.4:1", "T")

	// Track the target host as draining in the host manager
	target := &hostConn{hostID: hostID, sessionID: "s1"}
	target.setDraining()
	rt.hosts.Register(target)

	caller := &hostConn{hostID: "caller", sessionID: "s2"}
	resp := dispatchReq(t, rt, caller, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1"})

	perr, ok := resp.AsError()
	require.True(t, ok)
	assert.Equal(t, protocol.ErrCodeRetryLater, perr.Code)
	assert.True(t, perr.Retryable())
	d, hasRetry := perr.RetryAfter()
	require.True(t, hasRetry)
	assert.Positive(t, d)
}

func TestHandleStartDrainKeepsHostRegistered(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.0.0.20:1", protocol.ActorHostType{ActorType: "T"})

	// Activate an actor on the host so we can prove its placement survives starting the drain
	aref := ref.NewActorRef("T", "a1")
	_, err := prov.LookupActor(t.Context(), aref, components.LookupActorOpts{})
	require.NoError(t, err)

	resp := dispatchReq(t, rt, c, protocol.KindStartDrain, protocol.StartDrainRequest{})
	require.Equal(t, protocol.KindStartDrainResponse, resp.Kind)

	// The host is marked draining while remaining registered with its actor still active until KindUnregisterHost arrives
	assert.True(t, c.IsDraining())
	_, err = prov.LookupActor(t.Context(), aref, components.LookupActorOpts{ActiveOnly: true})
	require.NoError(t, err, "the active actor must still be placed while the host is draining")
}

func TestHandleStartDrainExcludesHostFromNewPlacements(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.0.0.25:1", protocol.ActorHostType{ActorType: "T"})

	resp := dispatchReq(t, rt, c, protocol.KindStartDrain, protocol.StartDrainRequest{})
	require.Equal(t, protocol.KindStartDrainResponse, resp.Kind)

	// The draining flag is persisted in the provider, so a lookup for a new actor finds no capable host
	_, err := prov.LookupActor(t.Context(), ref.NewActorRef("T", "new"), components.LookupActorOpts{})
	require.ErrorIs(t, err, components.ErrNoHost)

	// A second host that is not draining receives the new placement
	other := registerTestHost(t, prov, "10.0.0.26:1", "T")
	res, err := prov.LookupActor(t.Context(), ref.NewActorRef("T", "new"), components.LookupActorOpts{})
	require.NoError(t, err)
	assert.Equal(t, other, res.HostID)
}

func TestHandleUnregisterRemovesHostAndRespectsSessionOwnership(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.0.0.27:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewActorRef("T", "a1")
	_, err := prov.LookupActor(t.Context(), aref, components.LookupActorOpts{})
	require.NoError(t, err)

	resp := dispatchReq(t, rt, c, protocol.KindUnregisterHost, protocol.UnregisterHostRequest{})
	require.Equal(t, protocol.KindUnregisterHostResponse, resp.Kind)

	_, err = prov.LookupActor(t.Context(), aref, components.LookupActorOpts{ActiveOnly: true})
	require.ErrorIs(t, err, components.ErrNoActor)

	// A registration reattached under another session on a second replica survives a stale session's unregister
	c2 := connectTestHost(t, rt, prov, "10.0.0.28:1", protocol.ActorHostType{ActorType: "T"})
	_, err = prov.LookupActor(t.Context(), aref, components.LookupActorOpts{})
	require.NoError(t, err)

	reattached, err := prov.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:        c2.address,
		ActorTypes:     []components.ActorHostType{{ActorType: "T", IdleTimeout: time.Minute}},
		ExistingHostID: c2.hostID,
		SessionID:      "newer-session",
	})
	require.NoError(t, err)
	require.True(t, reattached.Reattached)

	staleResp := dispatchReq(t, rt, c2, protocol.KindUnregisterHost, protocol.UnregisterHostRequest{})
	require.Equal(t, protocol.KindUnregisterHostResponse, staleResp.Kind)

	_, err = prov.LookupActor(t.Context(), aref, components.LookupActorOpts{ActiveOnly: true})
	require.NoError(t, err)
}

func TestHandleRemoveActor(t *testing.T) {
	rt, prov := newTestRuntime(t)
	rt.placementCache = ttlcache.NewCache[string, *cachedPlacement](&ttlcache.CacheOptions{MaxTTL: rt.placementCacheTTL()})
	defer rt.placementCache.Stop()

	hostID := registerTestHost(t, prov, "10.0.0.10:1", "T")
	c := &hostConn{hostID: hostID, sessionID: "s1"}

	t.Run("removes an active actor and clears its cached placement", func(t *testing.T) {
		// A lookup activates the actor and caches its placement
		resp := dispatchReq(t, rt, c, protocol.KindLookupActor, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1"})
		require.Equal(t, protocol.KindLookupActorResponse, resp.Kind)
		_, cached := rt.placementCache.Get(ref.NewActorRef("T", "a1").String())
		require.True(t, cached, "lookup should have cached the placement")

		// Removing the actor acknowledges and drops the cache entry
		removeResp := dispatchReq(t, rt, c, protocol.KindRemoveActor, protocol.RemoveActorRequest{ActorType: "T", ActorID: "a1"})
		assert.Equal(t, protocol.KindRemoveActorResponse, removeResp.Kind)
		_, stillCached := rt.placementCache.Get(ref.NewActorRef("T", "a1").String())
		assert.False(t, stillCached, "remove should have cleared the cached placement")
	})

	t.Run("reports not active for an actor that is not active", func(t *testing.T) {
		resp := dispatchReq(t, rt, c, protocol.KindRemoveActor, protocol.RemoveActorRequest{ActorType: "T", ActorID: "never-activated"})
		requireError(t, resp, protocol.ErrCodeActorNotActive)
	})

	t.Run("missing actor identity is a bad request", func(t *testing.T) {
		resp := dispatchReq(t, rt, c, protocol.KindRemoveActor, protocol.RemoveActorRequest{ActorType: "T"})
		requireError(t, resp, protocol.ErrCodeBadRequest)
	})
}

func TestHandleState(t *testing.T) {
	rt, prov := newTestRuntime(t)
	hostID := registerTestHost(t, prov, "10.0.0.5:1", "T")
	c := &hostConn{hostID: hostID, sessionID: "s1"}

	data := []byte("actor-state")

	t.Run("set then get round-trips the state", func(t *testing.T) {
		setResp := dispatchReq(t, rt, c, protocol.KindSetState, protocol.SetStateRequest{
			ActorType: "T",
			ActorID:   "a1",
			Data:      data,
		})
		assert.Equal(t, protocol.KindSetStateResponse, setResp.Kind)

		getResp := dispatchReq(t, rt, c, protocol.KindGetState, protocol.GetStateRequest{ActorType: "T", ActorID: "a1"})
		require.Equal(t, protocol.KindGetStateResponse, getResp.Kind)
		var out protocol.GetStateResponse
		require.NoError(t, getResp.DecodePayload(&out))
		assert.Equal(t, data, out.Data)
	})

	t.Run("get for missing state reports not found", func(t *testing.T) {
		resp := dispatchReq(t, rt, c, protocol.KindGetState, protocol.GetStateRequest{ActorType: "T", ActorID: "missing"})
		requireError(t, resp, protocol.ErrCodeStateNotFound)
	})

	t.Run("delete removes the state", func(t *testing.T) {
		delResp := dispatchReq(t, rt, c, protocol.KindDeleteState, protocol.DeleteStateRequest{ActorType: "T", ActorID: "a1"})
		assert.Equal(t, protocol.KindDeleteStateResponse, delResp.Kind)

		getResp := dispatchReq(t, rt, c, protocol.KindGetState, protocol.GetStateRequest{ActorType: "T", ActorID: "a1"})
		requireError(t, getResp, protocol.ErrCodeStateNotFound)

		// Deleting again reports not found
		delAgain := dispatchReq(t, rt, c, protocol.KindDeleteState, protocol.DeleteStateRequest{ActorType: "T", ActorID: "a1"})
		requireError(t, delAgain, protocol.ErrCodeStateNotFound)
	})
}

func TestHandleAlarm(t *testing.T) {
	rt, prov := newTestRuntime(t)
	hostID := registerTestHost(t, prov, "10.0.0.6:1", "T")
	c := &hostConn{hostID: hostID, sessionID: "s1"}

	const dueMs = int64(1_700_000_000_000)
	aref := protocol.AlarmRef{ActorType: "T", ActorID: "a1", Name: "wake"}

	t.Run("set then get round-trips the alarm", func(t *testing.T) {
		setResp := dispatchReq(t, rt, c, protocol.KindSetAlarm, protocol.SetAlarmRequest{
			AlarmRef:      aref,
			DueTimeUnixMs: dueMs,
			Interval:      "PT1M",
			Data:          []byte("d"),
		})
		assert.Equal(t, protocol.KindSetAlarmResponse, setResp.Kind)

		getResp := dispatchReq(t, rt, c, protocol.KindGetAlarm, protocol.GetAlarmRequest{AlarmRef: aref})
		require.Equal(t, protocol.KindGetAlarmResponse, getResp.Kind)
		var out protocol.GetAlarmResponse
		require.NoError(t, getResp.DecodePayload(&out))
		assert.Equal(t, dueMs, out.DueTimeUnixMs)
		assert.Equal(t, "PT1M", out.Interval)
		assert.Equal(t, []byte("d"), out.Data)
	})

	t.Run("get for missing alarm reports not found", func(t *testing.T) {
		resp := dispatchReq(t, rt, c, protocol.KindGetAlarm, protocol.GetAlarmRequest{
			ActorType: "T",
			ActorID:   "a1",
			Name:      "missing",
		})
		requireError(t, resp, protocol.ErrCodeAlarmNotFound)
	})

	t.Run("delete removes the alarm", func(t *testing.T) {
		delResp := dispatchReq(t, rt, c, protocol.KindDeleteAlarm, protocol.DeleteAlarmRequest{AlarmRef: aref})
		assert.Equal(t, protocol.KindDeleteAlarmResponse, delResp.Kind)

		delAgain := dispatchReq(t, rt, c, protocol.KindDeleteAlarm, protocol.DeleteAlarmRequest{AlarmRef: aref})
		requireError(t, delAgain, protocol.ErrCodeAlarmNotFound)
	})
}

func TestDispatchUnknownKind(t *testing.T) {
	rt, prov := newTestRuntime(t)
	hostID := registerTestHost(t, prov, "10.0.0.7:1", "T")
	c := &hostConn{hostID: hostID, sessionID: "s1"}

	env := protocol.NewEnvelope("totally.unknown", nil)
	env.HostID = c.hostID
	env.SessionID = c.sessionID
	resp := rt.dispatch(t.Context(), c, env)
	requireError(t, resp, protocol.ErrCodeBadRequest)
}

func TestDispatchSupersededSession(t *testing.T) {
	rt, prov := newTestRuntime(t)
	hostID := registerTestHost(t, prov, "10.0.0.8:1", "T")
	c := &hostConn{hostID: hostID, sessionID: "s1"}

	// A request carrying a different or empty session ID is rejected
	env, err := protocol.NewRequest(protocol.KindHealthCheck, protocol.HealthCheckRequest{})
	require.NoError(t, err)
	env.HostID = c.hostID
	env.SessionID = "stale-session"
	resp := rt.dispatch(t.Context(), c, env)
	requireError(t, resp, protocol.ErrCodeSessionSuperseded)

	emptySessionEnv, err := protocol.NewRequest(protocol.KindHealthCheck, protocol.HealthCheckRequest{})
	require.NoError(t, err)
	emptySessionEnv.HostID = c.hostID
	resp = rt.dispatch(t.Context(), c, emptySessionEnv)
	requireError(t, resp, protocol.ErrCodeSessionSuperseded)

	// Once a newer connection supersedes c in HostManager, c is rejected even when req.SessionID matches c.sessionID
	rt.hosts.Register(c)
	c2 := &hostConn{hostID: hostID, sessionID: "s2"}
	rt.hosts.Register(c2)
	sameOldEnv, err := protocol.NewRequest(protocol.KindHealthCheck, protocol.HealthCheckRequest{})
	require.NoError(t, err)
	sameOldEnv.HostID = c.hostID
	sameOldEnv.SessionID = c.sessionID
	resp = rt.dispatch(t.Context(), c, sameOldEnv)
	requireError(t, resp, protocol.ErrCodeSessionSuperseded)

	// A cross-replica reattach updates the provider's SessionID, so a stale connection on an old runtime replica cannot mark the host draining
	reattachRes, err := prov.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:        "10.0.0.8:1",
		ExistingHostID: hostID,
		SessionID:      "s3-on-replica-2",
	})
	require.NoError(t, err)
	require.True(t, reattachRes.Reattached)

	staleReplicaResp := dispatchReq(t, rt, c2, protocol.KindStartDrain, protocol.StartDrainRequest{})
	requireError(t, staleReplicaResp, protocol.ErrCodeSessionSuperseded)
	hosts, err := prov.ListHosts(t.Context())
	require.NoError(t, err)
	assert.Len(t, hosts, 1, "superseded session on old runtime must not mark the new session draining")
}

func TestFailedRegistrationMissingPubKeyDoesNotLeakInHostManager(t *testing.T) {
	rt, _ := newTestRuntime(t)
	c := &hostConn{}
	req, err := protocol.NewRequest(protocol.KindRegisterHost, protocol.RegisterHostRequest{
		Address: "10.0.0.99:1",
		Auth:    protocol.RegisterAuth{Method: "psk"},
		// Omit WorkloadPubKey so certificate issuance is rejected
	})
	require.NoError(t, err)

	resp := rt.handleRegister(t.Context(), c, req, protocol.ProtocolVersionV2, nil, []byte("proof"))
	requireError(t, resp, protocol.ErrCodeBadRequest)
	assert.Zero(t, rt.hosts.Count(), "failed registration must not leak a hostConn in HostManager")
}

func TestHandleRegisterRejectsMalformedAddresses(t *testing.T) {
	rt, _ := newTestRuntime(t)
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	for _, bad := range []protocol.RegisterHostRequest{
		{Address: "127.0.0.1:7000/runtime/v1/peer#"},
		{Address: "127.0.0.1:7000?foo=bar"},
		{Address: "0.0.0.0:7000"},
		{Address: "[::]:7000"},
		{Address: "127.0.0.1:0"},
		{
			Address:    "client-only-123.invalid:0",
			ActorTypes: []protocol.ActorHostType{{ActorType: "T"}},
		},
	} {
		bad.Auth = protocol.RegisterAuth{Method: "psk"}
		bad.WorkloadPubKey = pub
		req, reqErr := protocol.NewRequest(protocol.KindRegisterHost, bad)
		require.NoError(t, reqErr)
		req.ProtocolVersion = protocol.ProtocolVersionV1
		resp := rt.handleRegister(t.Context(), &hostConn{}, req, protocol.ProtocolVersionV1, nil, []byte("proof"))
		requireError(t, resp, protocol.ErrCodeBadRequest)
	}
}

func TestRuntimeServerCertRenewal(t *testing.T) {
	rt, prov := newTestRuntime(t)
	t.Cleanup(func() {
		rt.peers.Close()
		_ = prov.Close()
	})
	fakeClock := clocktesting.NewFakeClock(time.Now())
	rt.clock = fakeClock
	rt.serverCertNotAfter.Store(fakeClock.Now().Add(runtimeServerCertTTL).UnixMilli())

	beforeCert, err := rt.serverTLSConfig.GetCertificate(nil)
	require.NoError(t, err)
	initialSerial := beforeCert.Leaf.SerialNumber

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- rt.runServerCertRenewal(ctx)
	}()

	require.Eventually(t, fakeClock.HasWaiters, time.Second, 5*time.Millisecond)
	fakeClock.Step(runtimeServerCertTTL / 2)

	require.Eventually(t, func() bool {
		afterCert, gErr := rt.serverTLSConfig.GetCertificate(nil)
		return gErr == nil && afterCert.Leaf.SerialNumber.Cmp(initialSerial) != 0
	}, time.Second, 5*time.Millisecond)

	srvCert, err := rt.serverTLSConfig.GetCertificate(nil)
	require.NoError(t, err)
	peerCliCert, err := rt.certHolder.GetClientCertificate(nil)
	require.NoError(t, err)
	assert.Equal(t, srvCert.Leaf.SerialNumber, peerCliCert.Leaf.SerialNumber)

	cancel()
	runErr := <-done
	require.NoError(t, runErr)
}
