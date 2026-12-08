package remote

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/hosttls"
	"github.com/italypaleale/francis/internal/runtime"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
	"github.com/italypaleale/francis/protocol"
)

// rootsPEM returns the PEM-encoded test roots of the given algorithms, as print-ca prints them
func rootsPEM(t *testing.T, algs ...ca.Algorithm) [][]byte {
	t.Helper()
	roots, err := runtime.CABundlePEM(testRuntimePSK)
	require.NoError(t, err)

	out := make([][]byte, 0, len(roots))
	for _, r := range roots {
		for _, a := range algs {
			if r.Algorithm == a {
				out = append(out, r.PEM)
			}
		}
	}
	return out
}

// sharedProvider lets several runtimes use one in-memory provider, the way replicas share a database
// The in-memory provider runs only once and returns ErrAlreadyRunning to a second Run, which would stop the second runtime, so each runtime's Run of it only waits for the runtime to stop
type sharedProvider struct {
	components.ActorProvider
}

func (sharedProvider) Run(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

// startCryptoRuntime runs a runtime on the provider until the returned function stops it
func startCryptoRuntime(t *testing.T, prov components.ActorProvider, addr string, opts ...runtime.RuntimeOption) (stop func()) {
	t.Helper()

	all := append([]runtime.RuntimeOption{
		runtime.WithBind(addr),
		runtime.WithAlarmsPollInterval(time.Hour),
		runtime.WithRuntimePSKs(testRuntimePSK),
		runtime.WithHostBootstrapPSK(testHostPSK),
		runtime.WithLogger(testLogger()),
	}, opts...)
	rt, err := runtime.NewRuntime(sharedProvider{ActorProvider: prov}, all...)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- rt.Run(ctx)
	}()

	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case runErr := <-done:
			require.NoError(t, runErr)
		case <-time.After(15 * time.Second):
			t.Fatal("runtime did not stop")
		}
	}
	t.Cleanup(stop)
	return stop
}

// newPinnedClient returns a runtime client that pins the given roots and bootstraps with the host PSK
func newPinnedClient(t *testing.T, addresses []string, pins [][]byte, forceLegacy bool) *runtimeClient {
	t.Helper()

	holder := certholder.New(nil, nil)
	trust, err := newTrustStore(holder, pins)
	require.NoError(t, err)
	floor := featurelevel.NewFloor()
	psk, err := bootstrapauth.NewPSK(testHostPSK)
	require.NoError(t, err)

	return newRuntimeClient(runtimeClientConfig{
		addresses:         addresses,
		peerAddress:       "127.0.0.1:7100",
		actorTypes:        []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
		tlsConfig:         hosttls.RuntimeClientTLSConfig(holder, floor),
		holder:            holder,
		trust:             trust,
		floor:             floor,
		forceLegacyCrypto: forceLegacy,
		bootstrapPSK:      psk,
		minBackoff:        50 * time.Millisecond,
		maxBackoff:        200 * time.Millisecond,
		log:               testLogger(),
	})
}

// testLogger returns a discarding logger, or one writing to stderr when CRYPTO_TEST_DEBUG is set
func testLogger() *slog.Logger {
	if os.Getenv("CRYPTO_TEST_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.DiscardHandler)
}

// newTestProvider returns an in-memory provider with short health check and floor settle windows
func newTestProvider(t *testing.T) *standalone.StandaloneMemory {
	t.Helper()
	return newTestProviderWithSettle(t, 500*time.Millisecond)
}

// newTestProviderWithSettle returns an in-memory provider with a custom feature floor settle time
func newTestProviderWithSettle(t *testing.T, settle time.Duration) *standalone.StandaloneMemory {
	t.Helper()
	prov, err := standalone.NewStandaloneMemory(slog.New(slog.DiscardHandler), standalone.StandaloneMemoryOptions{}, components.ProviderConfig{
		HostHealthCheckDeadline:   2 * time.Second,
		AlarmsLeaseDuration:       20 * time.Second,
		AlarmsFetchAheadInterval:  2500 * time.Millisecond,
		AlarmsFetchAheadBatchSize: 25,
		FeatureFloorSettleTime:    settle,
	})
	require.NoError(t, err)
	err = prov.Init(t.Context())
	require.NoError(t, err)
	return prov
}

// hostLevel returns the feature level the provider records for a host, or -1 if the host isn't registered
// A missing host can't be confused with the baseline level 0 this way
func hostLevel(t *testing.T, prov components.ActorProvider, hostID string) components.FeatureLevel {
	t.Helper()
	hosts, err := prov.ListHosts(t.Context())
	require.NoError(t, err)
	for _, h := range hosts {
		if h.HostID == hostID {
			return h.FeatureLevel
		}
	}
	return -1
}

func TestRemoteHostConvertsByRenewal(t *testing.T) {
	prov := newTestProvider(t)
	addrA := freeUDPAddr(t)
	addrB := freeUDPAddr(t)

	// Runtime A is still held at the baseline level, the way an upgrade with forceLegacyCrypto does
	stopA := startCryptoRuntime(t, prov, addrA, runtime.WithForceLegacyCrypto(true))

	// The host pins both roots, so it's at the TrustPQ level, and enrolls with Ed25519 since the runtime presents Ed25519
	rc := newPinnedClient(t, []string{addrA, addrB}, rootsPEM(t, ca.AlgorithmMLDSA87, ca.AlgorithmEd25519), false)
	go func() {
		_ = rc.Run(t.Context())
	}()
	select {
	case <-rc.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host did not connect to the runtime")
	}
	hostID := rc.HostID()
	assert.Equal(t, ca.AlgorithmEd25519, rc.certAlgorithm())
	assert.Equal(t, featurelevels.TrustPQ(), rc.featureLevel())
	assert.Equal(t, featurelevels.TrustPQ(), hostLevel(t, prov, hostID))

	// Runtime B is upgraded and doesn't hold the floor, but A still does
	// Wait for B to register, so both runtimes are running before A goes away
	startCryptoRuntime(t, prov, addrB)
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		runtimes, lErr := prov.ListRuntimes(t.Context())
		assert.NoError(c, lErr)
		assert.Len(c, runtimes, 2)
	}, 10*time.Second, 20*time.Millisecond)
	floor, err := prov.RaiseFeatureFloor(t.Context())
	require.NoError(t, err)
	assert.Equal(t, components.FeatureLevel(0), floor)

	// Once A goes away, the floor rises, and the host converts by renewal: it keeps its host ID and needs no new bootstrap credential
	stopA()
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, ca.AlgorithmMLDSA87, rc.certAlgorithm())
		assert.Equal(c, hostID, rc.HostID())
		assert.Equal(c, featurelevels.PQ(), hostLevel(t, prov, hostID))
	}, 20*time.Second, 50*time.Millisecond)

	// With every member at the PQ level, the floor reaches it, and the host stops trusting Ed25519 when the runtime reports it
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		floor, fErr := prov.RaiseFeatureFloor(t.Context())
		assert.NoError(c, fErr)
		assert.Equal(c, featurelevels.PQ(), floor)
		assert.True(c, rc.cfg.trust.legacyRetired())
	}, 20*time.Second, 50*time.Millisecond)
	assert.Equal(t, hostID, rc.HostID())
	_, _, _, version, runtimeAlg := rc.sessionSnapshot()
	assert.Equal(t, protocol.ProtocolVersionV2, version)
	assert.Equal(t, ca.AlgorithmMLDSA87, runtimeAlg)
}

func TestRemoteHostConvertsOnHealthCheckWhileRuntimeStaysUp(t *testing.T) {
	prov := newTestProvider(t)
	addrLegacy := freeUDPAddr(t)
	addrUpgraded := freeUDPAddr(t)

	// Start the legacy-held runtime first so the cluster floor stays at 0 when the upgraded runtime joins
	stopLegacy := startCryptoRuntime(t, prov, addrLegacy, runtime.WithForceLegacyCrypto(true))
	startCryptoRuntime(t, prov, addrUpgraded)
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		runtimes, lErr := prov.ListRuntimes(t.Context())
		assert.NoError(c, lErr)
		assert.Len(c, runtimes, 2)
	}, 10*time.Second, 20*time.Millisecond)

	// Connect the host only to the upgraded runtime, which presents Ed25519 while the floor is 0 and stays running for the whole test
	rc := newPinnedClient(t, []string{addrUpgraded}, rootsPEM(t, ca.AlgorithmMLDSA87, ca.AlgorithmEd25519), false)
	go func() {
		_ = rc.Run(t.Context())
	}()
	select {
	case <-rc.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host did not connect to the runtime")
	}
	hostID := rc.HostID()
	assert.Equal(t, ca.AlgorithmEd25519, rc.certAlgorithm())
	assert.Equal(t, featurelevels.TrustPQ(), rc.featureLevel())
	assert.Equal(t, featurelevels.TrustPQ(), hostLevel(t, prov, hostID))

	// Stop the unrelated legacy runtime so the floor advances to 1 without dropping the host's connection to addrUpgraded
	stopLegacy()

	// The host must learn the new floor from its health check, convert its certificate by renewal, reconnect to addrUpgraded, and advance the cluster floor to 2
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, ca.AlgorithmMLDSA87, rc.certAlgorithm())
		assert.Equal(c, hostID, rc.HostID())
		assert.Equal(c, featurelevels.PQ(), hostLevel(t, prov, hostID))
		assert.True(c, rc.cfg.trust.legacyRetired())
	}, 20*time.Second, 50*time.Millisecond)

	_, _, _, version, runtimeAlg := rc.sessionSnapshot()
	assert.Equal(t, protocol.ProtocolVersionV2, version)
	assert.Equal(t, ca.AlgorithmMLDSA87, runtimeAlg)
}

func TestRemoteHostKeepsLegacyHostConnectedAcrossRuntimeRestart(t *testing.T) {
	prov := newTestProviderWithSettle(t, 5*time.Second)
	addr := freeUDPAddr(t)

	// Start a legacy-crypto runtime to hold the floor at 0
	stopOld := startCryptoRuntime(t, prov, addr, runtime.WithForceLegacyCrypto(true))

	// Connect a host that pins only the Ed25519 root
	rc := newPinnedClient(t, []string{addr}, rootsPEM(t, ca.AlgorithmEd25519), false)
	go func() {
		_ = rc.Run(t.Context())
	}()
	select {
	case <-rc.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host did not connect to the runtime")
	}
	require.Equal(t, components.FeatureLevel(0), hostLevel(t, prov, rc.HostID()))

	// Replace the runtime after the health check deadline expires so the host appears dead when the upgraded runtime joins
	stopOld()
	time.Sleep(3 * time.Second)
	startCryptoRuntime(t, prov, addr)

	// Reconnecting within the settle window re-registers the host at level 0 and cancels the pending raise
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		hosts, err := prov.ListHosts(t.Context())
		assert.NoError(c, err)
		assert.Len(c, hosts, 1)
	}, 10*time.Second, 50*time.Millisecond)

	// Verify the floor remains 0 and the host stays connected past the settle window
	time.Sleep(6 * time.Second)
	floor, err := prov.RaiseFeatureFloor(t.Context())
	require.NoError(t, err)
	assert.Equal(t, components.FeatureLevel(0), floor)
	hosts, err := prov.ListHosts(t.Context())
	require.NoError(t, err)
	require.Len(t, hosts, 1)
	assert.Equal(t, components.FeatureLevel(0), hosts[0].FeatureLevel)
	_, _, _, version, runtimeAlg := rc.sessionSnapshot()
	assert.Equal(t, protocol.ProtocolVersionV1, version)
	assert.Equal(t, ca.AlgorithmEd25519, runtimeAlg)
}

func TestRemoteHostKeepsBootstrappedSessionWhenEd25519IsRetired(t *testing.T) {
	prov := newTestProvider(t)
	addr := freeUDPAddr(t)

	// Hold the floor at TrustPQ (1) so the runtime presents ML-DSA-87 without retiring Ed25519 yet
	_, err := prov.RegisterRuntime(t.Context(), components.RegisterRuntimeReq{
		RuntimeID:    "held",
		Address:      "10.9.0.1:7000",
		TTL:          time.Hour,
		FeatureLevel: featurelevels.TrustPQ(),
	})
	require.NoError(t, err)
	startCryptoRuntime(t, prov, addr)

	// Bootstrap a v2 host, which presents no client certificate on the initial session and receives an ML-DSA-87 workload certificate
	rc := newPinnedClient(t, []string{addr}, rootsPEM(t, ca.AlgorithmMLDSA87, ca.AlgorithmEd25519), false)
	go func() {
		_ = rc.Run(t.Context())
	}()
	select {
	case <-rc.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host did not connect to the runtime")
	}
	session, _, _, version, runtimeAlg := rc.sessionSnapshot()
	require.Equal(t, protocol.ProtocolVersionV2, version)
	require.Equal(t, ca.AlgorithmMLDSA87, runtimeAlg)
	require.Equal(t, ca.AlgorithmMLDSA87, rc.certAlgorithm())

	// Once the membership goes away the floor reaches PQ and the cluster retires Ed25519
	err = prov.UnregisterRuntime(t.Context(), "held", "10.9.0.1:7000")
	require.NoError(t, err)
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.True(c, rc.cfg.trust.legacyRetired())
	}, 20*time.Second, 50*time.Millisecond)

	// The bootstrapped session uses no Ed25519 credential, so the runtime keeps it open
	assert.Never(t, func() bool {
		current, _, _, _, _ := rc.sessionSnapshot()
		return current != session
	}, 2*time.Second, 50*time.Millisecond, "the runtime closed a v2 session that bootstrapped")
}

func TestRemoteHostLevels(t *testing.T) {
	prov := newTestProvider(t)
	addr := freeUDPAddr(t)
	startCryptoRuntime(t, prov, addr, runtime.WithForceLegacyCrypto(true))

	t.Run("a host without the ML-DSA-87 pin is at the baseline level", func(t *testing.T) {
		rc := newPinnedClient(t, []string{addr}, rootsPEM(t, ca.AlgorithmEd25519), false)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			_ = rc.Run(ctx)
		}()
		select {
		case <-rc.Ready():
		case <-time.After(15 * time.Second):
			t.Fatal("host did not connect to the runtime")
		}
		assert.Equal(t, components.FeatureLevel(0), rc.featureLevel())
		assert.Equal(t, components.FeatureLevel(0), hostLevel(t, prov, rc.HostID()))

		// A session authenticated with Ed25519 can't add ML-DSA-87 trust, even though the runtime sends the roots
		assert.False(t, rc.cfg.trust.trustsMLDSA87())
	})

	t.Run("a host with forceLegacyCrypto is at the baseline level", func(t *testing.T) {
		rc := newPinnedClient(t, []string{addr}, rootsPEM(t, ca.AlgorithmMLDSA87, ca.AlgorithmEd25519), true)
		assert.Equal(t, components.FeatureLevel(0), rc.featureLevel())
	})
}

func TestRemoteHostRejectedBelowFloor(t *testing.T) {
	prov := newTestProvider(t)
	addr := freeUDPAddr(t)

	// A new cluster switches on its own, so a host that can't follow is rejected for good
	startCryptoRuntime(t, prov, addr)
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		floor, err := prov.RaiseFeatureFloor(t.Context())
		assert.NoError(c, err)
		assert.Equal(c, featurelevels.PQ(), floor)
	}, 10*time.Second, 50*time.Millisecond)

	t.Run("forceLegacyCrypto stops the host", func(t *testing.T) {
		rc := newPinnedClient(t, []string{addr}, rootsPEM(t, ca.AlgorithmMLDSA87, ca.AlgorithmEd25519), true)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		err := rc.Run(ctx)
		require.ErrorIs(t, err, errFatalRegistration)
	})

	t.Run("a host pinning only the ML-DSA-87 root enrolls with v2", func(t *testing.T) {
		rc := newPinnedClient(t, []string{addr}, rootsPEM(t, ca.AlgorithmMLDSA87), false)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			_ = rc.Run(ctx)
		}()
		select {
		case <-rc.Ready():
		case <-time.After(15 * time.Second):
			t.Fatal("host did not connect to the runtime")
		}
		assert.Equal(t, ca.AlgorithmMLDSA87, rc.certAlgorithm())
		assert.Equal(t, featurelevels.PQ(), hostLevel(t, prov, rc.HostID()))
		assert.True(t, rc.cfg.trust.legacyRetired())
	})
}
