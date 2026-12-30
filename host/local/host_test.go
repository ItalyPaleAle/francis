package local

import (
	"context"
	"crypto/x509"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/peer"

	"github.com/cenkalti/backoff/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/host"
	"github.com/italypaleale/francis/internal/actorcore"
	components_mocks "github.com/italypaleale/francis/internal/mocks/components"
	"github.com/italypaleale/francis/internal/testutil"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
)

// Interface assertion
var _ host.Host = (*Host)(nil)

func TestRunHealthChecks(t *testing.T) {
	t.Run("successful health checks with regular interval", func(t *testing.T) {
		clock := clocktesting.NewFakeClock(time.Now())

		// Create logger
		logBuf := &testutil.ConcurrentBuffer{}
		log := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		}))

		// Create a mocked actor provider
		provider := components_mocks.NewMockActorProvider(t)
		const healthCheckInterval = 30 * time.Second
		provider.
			On("HealthCheckPolicy").
			Return(components.NewHealthCheckPolicy(40 * time.Second)).
			Maybe()

		// Create a minimal host for testing
		host := &Host{
			floor:                  featurelevel.NewFloor(),
			recordedLevel:          featurelevels.TrustPQ(),
			actorProvider:          provider,
			log:                    log,
			clock:                  clock,
			hostID:                 "test-host-123",
			providerRequestTimeout: 15 * time.Second,
		}

		// Set up expectations for successful health checks
		healthChecks := &atomic.Int32{}
		provider.
			On("UpdateActorHost",
				mock.MatchedBy(testutil.MatchContextInterface),
				"test-host-123",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true, ReturnFeatureFloor: true},
			).
			Run(func(mock.Arguments) {
				healthChecks.Add(1)
			}).
			Return(components.UpdateActorHostRes{}, nil).
			Times(3)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		// Start runHealthChecks in a goroutine
		errCh := make(chan error, 1)
		go func() {
			errCh <- host.runHealthChecks(ctx)
		}()

		// Wait for the ticker to exist so the first clock advance cannot race with startup
		require.Eventually(t, clock.HasWaiters, time.Second, 10*time.Millisecond, "health check ticker did not start")

		// Consume each tick before advancing again because the fake ticker only retains one pending event
		for want := int32(1); want <= 3; want++ {
			clock.Step(healthCheckInterval)
			require.Eventually(t, func() bool {
				return healthChecks.Load() == want
			}, time.Second, 10*time.Millisecond, "health check %d did not run", want)
		}

		// Cancel the context to stop the health checks
		cancel()

		// Wait for the function to return
		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("runHealthChecks did not return within expected time")
		}

		// Verify the stop message was logged
		assert.Contains(t, logBuf.String(), "Stopped background health checks")

		// Assert expected method calls
		provider.AssertExpectations(t)
	})

	t.Run("health check with retries on temporary errors", func(t *testing.T) {
		clock := clocktesting.NewFakeClock(time.Now())

		// Create logger
		logBuf := &testutil.ConcurrentBuffer{}
		log := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		}))

		// Create a mocked actor provider
		provider := components_mocks.NewMockActorProvider(t)
		const healthCheckInterval = 100 * time.Millisecond
		provider.
			On("HealthCheckPolicy").
			Return(components.NewHealthCheckPolicy(2 * healthCheckInterval)).
			Maybe()

		// Create a minimal host for testing
		host := &Host{
			floor:                  featurelevel.NewFloor(),
			recordedLevel:          featurelevels.TrustPQ(),
			actorProvider:          provider,
			log:                    log,
			clock:                  clock,
			hostID:                 "test-host-456",
			providerRequestTimeout: 5 * time.Second,
		}

		// Make the first attempt and its retry fail before the final retry succeeds
		// A following sequence verifies that the policy resets the retry state
		tempError := errors.New("temporary network error")
		callCount := &atomic.Int32{}
		recordCall := func(mock.Arguments) {
			callCount.Add(1)
		}
		provider.
			On("UpdateActorHost",
				mock.MatchedBy(testutil.MatchContextInterface),
				"test-host-456",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true, Retry: false, ReturnFeatureFloor: true},
			).
			Run(recordCall).
			Return(components.UpdateActorHostRes{}, tempError).
			Once()
		provider.
			On("UpdateActorHost",
				mock.MatchedBy(testutil.MatchContextInterface),
				"test-host-456",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true, Retry: true, ReturnFeatureFloor: true},
			).
			Run(recordCall).
			Return(components.UpdateActorHostRes{}, tempError).
			Once()
		provider.
			On("UpdateActorHost",
				mock.MatchedBy(testutil.MatchContextInterface),
				"test-host-456",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true, Retry: true, ReturnFeatureFloor: true},
			).
			Run(recordCall).
			Return(components.UpdateActorHostRes{}, nil).
			Once()
		provider.
			On("UpdateActorHost",
				mock.MatchedBy(testutil.MatchContextInterface),
				"test-host-456",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true, Retry: false, ReturnFeatureFloor: true},
			).
			Run(recordCall).
			Return(components.UpdateActorHostRes{}, nil).
			Once()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		// Start runHealthChecks in a goroutine
		errCh := make(chan error, 1)
		go func() {
			errCh <- host.runHealthChecks(ctx)
		}()

		// Wait for the method to start
		assert.Eventually(t, func() bool {
			return strings.Contains(logBuf.String(), "Starting background health checks")
		}, time.Second, 10*time.Millisecond)

		// Wait for the ticker before advancing the fake clock so startup cannot lose the tick
		require.Eventually(t, clock.HasWaiters, time.Second, 10*time.Millisecond, "health check ticker did not start")

		// Trigger one sequence and wait for all three attempts to finish
		clock.Step(healthCheckInterval)
		require.Eventually(t, func() bool {
			return callCount.Load() == 3
		}, time.Second, 10*time.Millisecond, "health check retries did not finish")

		// Confirm temporary errors were reported before the successful retry
		require.Eventually(t, func() bool {
			logContent := logBuf.String()
			return strings.Contains(logContent, "Health check error, will retry") &&
				strings.Contains(logContent, "temporary network error")
		}, time.Second, 10*time.Millisecond)

		// Trigger the next sequence and verify its first attempt is not marked as a retry
		clock.Step(healthCheckInterval)
		require.Eventually(t, func() bool {
			return callCount.Load() == 4
		}, time.Second, 10*time.Millisecond, "next health check sequence did not run")

		// Cancel the context to stop the health checks
		cancel()

		// Wait for the function to return
		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(3 * time.Second):
			t.Fatal("runHealthChecks did not return within expected time")
		}

		// Assert expected method calls
		provider.AssertExpectations(t)
	})

	t.Run("health check fails permanently with ErrHostUnregistered", func(t *testing.T) {
		clock := clocktesting.NewFakeClock(time.Now())

		// Create logger
		logBuf := &testutil.ConcurrentBuffer{}
		log := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		}))

		// Create a mocked actor provider
		provider := components_mocks.NewMockActorProvider(t)
		const healthCheckInterval = 5 * time.Second
		provider.
			On("HealthCheckPolicy").
			Return(components.NewHealthCheckPolicy(10 * time.Second)).
			Maybe()

		// Create a minimal host for testing
		host := &Host{
			floor:                  featurelevel.NewFloor(),
			recordedLevel:          featurelevels.TrustPQ(),
			actorProvider:          provider,
			log:                    log,
			clock:                  clock,
			hostID:                 "test-host-789",
			providerRequestTimeout: 5 * time.Second,
		}

		// Set up expectations: call fails with ErrHostUnregistered (permanent error)
		// Should only be called once, no retries for permanent errors
		provider.
			On(
				"UpdateActorHost",
				mock.MatchedBy(testutil.MatchContextInterface),
				"test-host-789",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true, ReturnFeatureFloor: true},
			).
			Return(components.UpdateActorHostRes{}, components.ErrHostUnregistered).
			Once()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		// Start runHealthChecks in a goroutine
		errCh := make(chan error, 1)
		go func() {
			errCh <- host.runHealthChecks(ctx)
		}()

		// Wait for the method to start
		assert.Eventually(t, func() bool {
			return strings.Contains(logBuf.String(), "Starting background health checks")
		}, time.Second, 10*time.Millisecond)

		// Advance time to trigger first health check (which will fail permanently)
		clock.Step(healthCheckInterval)

		// Wait for the function to return with the permanent error
		select {
		case err := <-errCh:
			require.Error(t, err)
			require.ErrorContains(t, err, "failed to perform health check")
			require.ErrorIs(t, err, components.ErrHostUnregistered)
			require.ErrorIs(t, err, backoff.ErrPermanent)
		case <-time.After(2 * time.Second):
			t.Fatal("runHealthChecks did not return within expected time")
		}

		// Verify the error was logged
		assert.Contains(t, logBuf.String(), "Health check failed")

		// Assert expected method calls
		provider.AssertExpectations(t)
	})

	t.Run("health check keeps retrying until the budget is spent", func(t *testing.T) {
		// Every attempt during the outage fails right away, like a database proxy that refuses connections while its database is down
		persistentError := errors.New("persistent error")
		run := func(t *testing.T, outage time.Duration) (firstAttempt time.Time, recovered bool, errCh chan error) {
			t.Helper()

			provider := components_mocks.NewMockActorProvider(t)
			policy := components.NewHealthCheckPolicy(20 * time.Second)
			provider.On("HealthCheckPolicy").Return(policy)
			firstAttempt = time.Now().Add(policy.Interval())

			// Only the first attempt is not flagged as a retry, so the provider can check whether an earlier attempt landed before writing again
			provider.
				On("UpdateActorHost", mock.MatchedBy(testutil.MatchContextInterface), "test-host-retry", mock.Anything).
				Return(func(_ context.Context, _ string, req components.UpdateActorHostReq) (components.UpdateActorHostRes, error) {
					assert.Equal(t, time.Now().After(firstAttempt), req.Retry)
					if time.Since(firstAttempt) < outage {
						return components.UpdateActorHostRes{}, persistentError
					}
					recovered = true
					return components.UpdateActorHostRes{}, nil
				})

			host := &Host{
				floor:         featurelevel.NewFloor(),
				recordedLevel: featurelevels.TrustPQ(),
				actorProvider: provider,
				log:           slog.New(slog.DiscardHandler),
				clock:         clock.RealClock{},
				hostID:        "test-host-retry",
			}
			errCh = make(chan error, 1)
			go func() {
				errCh <- host.runHealthChecks(t.Context())
			}()

			// Stop right before the next health check would begin
			time.Sleep(policy.Interval() + policy.Budget() - time.Nanosecond)
			synctest.Wait()
			return firstAttempt, recovered, errCh
		}

		t.Run("survives an outage shorter than the budget", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, recovered, errCh := run(t, 7*time.Second)
				assert.True(t, recovered)
				assert.Empty(t, errCh, "the host should still be running")
			})
		})

		t.Run("gives up when the budget is spent", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				firstAttempt, _, errCh := run(t, time.Hour)
				assert.Empty(t, errCh, "the host should use the whole budget")

				err := <-errCh
				require.ErrorIs(t, err, persistentError)
				require.ErrorContains(t, err, "failed to perform health check")
				assert.Equal(t, 10*time.Second, time.Since(firstAttempt), "the host should stop before its registration can expire")
			})
		})
	})

	t.Run("context cancellation during health check", func(t *testing.T) {
		clock := clocktesting.NewFakeClock(time.Now())

		// Create logger
		logBuf := &testutil.ConcurrentBuffer{}
		log := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		}))

		// Create a mocked actor provider
		provider := components_mocks.NewMockActorProvider(t)
		healthCheckInterval := 1 * time.Hour // Long interval so we control when health checks happen
		provider.
			On("HealthCheckPolicy").
			Return(components.NewHealthCheckPolicy(healthCheckInterval + 10*time.Second)).
			Maybe()

		// Create a minimal host for testing
		host := &Host{
			floor:                  featurelevel.NewFloor(),
			recordedLevel:          featurelevels.TrustPQ(),
			actorProvider:          provider,
			log:                    log,
			clock:                  clock,
			hostID:                 "test-host-cancel",
			providerRequestTimeout: 5 * time.Second,
		}

		ctx, cancel := context.WithCancel(t.Context())

		// Start runHealthChecks in a goroutine
		errCh := make(chan error, 1)
		go func() {
			errCh <- host.runHealthChecks(ctx)
		}()

		// Wait for the method to start
		assert.Eventually(t, func() bool {
			return strings.Contains(logBuf.String(), "Starting background health checks")
		}, time.Second, 10*time.Millisecond)

		// Cancel the context before any health checks happen
		cancel()

		// Wait for the function to return with context cancellation error
		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("runHealthChecks did not return within expected time")
		}

		// Verify the stop message was logged
		assert.Contains(t, logBuf.String(), "Stopped background health checks")

		// No UpdateActorHost calls should have been made
		provider.AssertExpectations(t)
	})

	t.Run("sends the level only when it changes and reads the floor until it reaches the latest level", func(t *testing.T) {
		clock := clocktesting.NewFakeClock(time.Now())
		provider := components_mocks.NewMockActorProvider(t)
		const healthCheckInterval = 30 * time.Second
		provider.
			On("HealthCheckPolicy").
			Return(components.NewHealthCheckPolicy(40 * time.Second)).
			Maybe()

		// The host registered at the baseline level, but it trusts the ML-DSA-87 roots, so it now reports the TrustPQ level
		host := &Host{
			floor:                  featurelevel.NewFloor(),
			actorProvider:          provider,
			log:                    slog.New(slog.DiscardHandler),
			clock:                  clock,
			hostID:                 "test-host-levels",
			providerRequestTimeout: 15 * time.Second,
		}

		// The first health check reports the new level and gets back the floor it raised
		// At that floor the host presents ML-DSA-87, so the next one reports the PQ level
		// Once the floor is the latest level, the host neither reports an unchanged level nor reads the floor
		healthChecks := &atomic.Int32{}
		count := func(mock.Arguments) {
			healthChecks.Add(1)
		}
		provider.
			On("UpdateActorHost", mock.MatchedBy(testutil.MatchContextInterface), "test-host-levels",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true, FeatureLevel: featurelevels.TrustPQ(), ReturnFeatureFloor: true},
			).
			Run(count).
			Return(components.UpdateActorHostRes{FeatureFloor: featurelevels.TrustPQ()}, nil).
			Once()
		provider.
			On("UpdateActorHost", mock.MatchedBy(testutil.MatchContextInterface), "test-host-levels",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true, FeatureLevel: featurelevels.PQ(), ReturnFeatureFloor: true},
			).
			Run(count).
			Return(components.UpdateActorHostRes{FeatureFloor: featurelevels.PQ()}, nil).
			Once()
		provider.
			On("UpdateActorHost", mock.MatchedBy(testutil.MatchContextInterface), "test-host-levels",
				components.UpdateActorHostReq{UpdateLastHealthCheck: true},
			).
			Run(count).
			Return(components.UpdateActorHostRes{}, nil).
			Once()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- host.runHealthChecks(ctx)
		}()
		require.Eventually(t, clock.HasWaiters, time.Second, 10*time.Millisecond, "health check ticker did not start")

		// Consume each tick before advancing again because the fake ticker only retains one pending event
		floors := []components.FeatureLevel{featurelevels.TrustPQ(), featurelevels.PQ(), featurelevels.PQ()}
		var want int32
		for _, floor := range floors {
			want++
			clock.Step(healthCheckInterval)
			require.Eventually(t, func() bool {
				return healthChecks.Load() == want
			}, time.Second, 10*time.Millisecond, "health check %d did not run", want)
			assert.Eventually(t, func() bool {
				return host.floor.Get() == floor
			}, time.Second, 10*time.Millisecond, "the host did not follow the floor after health check %d", want)
		}

		cancel()
		err := <-errCh
		require.ErrorIs(t, err, context.Canceled)
		provider.AssertExpectations(t)
	})
}

func TestRegister(t *testing.T) {
	const deadline = 20 * time.Second

	// run registers a host whose provider answers with result, which receives the time since the first attempt
	run := func(t *testing.T, result func(elapsed time.Duration) error) (components.RegisterHostRes, time.Duration, error) {
		t.Helper()

		start := time.Now()
		provider := components_mocks.NewMockActorProvider(t)
		provider.On("HealthCheckPolicy").Return(components.NewHealthCheckPolicy(deadline))
		provider.
			On("RegisterHost", mock.MatchedBy(testutil.MatchContextInterface), components.RegisterHostReq{Address: "10.0.0.1:1414", ActorTypes: []components.ActorHostType{}}).
			Return(func(context.Context, components.RegisterHostReq) (components.RegisterHostRes, error) {
				err := result(time.Since(start))
				if err != nil {
					return components.RegisterHostRes{}, err
				}
				return components.RegisterHostRes{HostID: "new-host"}, nil
			})

		host := &Host{
			address:                "10.0.0.1:1414",
			core:                   &actorcore.Manager{},
			actorProvider:          provider,
			logSource:              slog.New(slog.DiscardHandler),
			providerRequestTimeout: 5 * time.Second,
		}
		res, err := host.register(t.Context())
		return res, time.Since(start), err
	}

	t.Run("waits for the registration of a crashed host to expire", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// The host crashed right after a health check, so its registration lives for the whole deadline
			res, elapsed, err := run(t, func(elapsed time.Duration) error {
				if elapsed <= deadline {
					return components.ErrHostAlreadyRegistered
				}
				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, "new-host", res.HostID)
			assert.LessOrEqual(t, elapsed, deadline+registerRetryInterval)
		})
	})

	t.Run("fails if a live host keeps the address", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, elapsed, err := run(t, func(time.Duration) error {
				return components.ErrHostAlreadyRegistered
			})
			require.ErrorIs(t, err, components.ErrHostAlreadyRegistered)
			assert.LessOrEqual(t, elapsed, deadline+registerRetryInterval)
		})
	})

	t.Run("fails right away on any other error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, elapsed, err := run(t, func(time.Duration) error {
				return components.ErrClusterFull
			})
			require.ErrorIs(t, err, components.ErrClusterFull)
			assert.Zero(t, elapsed)
		})
	})
}

func TestLocalHostSelfCertRenewal(t *testing.T) {
	fakeClock := clocktesting.NewFakeClock(time.Now())
	roots, err := cryptopolicy.DeriveRoots([][]byte{[]byte("0123456789abcdef0123456789abcdef")})
	require.NoError(t, err)
	floor := featurelevel.NewFloor()

	h := &Host{
		hostID: "host-renew-1",
		roots:  roots,
		floor:  floor,
		holder: certholder.New(nil, roots.Pool(floor.Get())),
		clock:  fakeClock,
		log:    slog.New(slog.DiscardHandler),
	}

	notAfter, err := h.issueSelfCert()
	require.NoError(t, err)
	h.selfCertNotAfter = notAfter
	initialSerial := h.holder.Certificate().Leaf.SerialNumber

	// At the baseline floor the host presents Ed25519 and reports the TrustPQ level, since it trusts the ML-DSA-87 roots it derives
	alg, err := ca.CertAlgorithm(h.holder.Certificate().Leaf)
	require.NoError(t, err)
	assert.Equal(t, ca.AlgorithmEd25519, alg)
	assert.Equal(t, featurelevels.TrustPQ(), h.featureLevel())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- h.runCertRenewal(ctx)
	}()

	require.Eventually(t, fakeClock.HasWaiters, time.Second, 5*time.Millisecond)
	fakeClock.Step(localCertTTL / 2)

	require.Eventually(t, func() bool {
		cur := h.holder.Certificate()
		return cur != nil && cur.Leaf.SerialNumber.Cmp(initialSerial) != 0
	}, time.Second, 5*time.Millisecond)

	cancel()
	runErr := <-done
	require.NoError(t, runErr)
}

func TestLocalHostFollowsFeatureFloor(t *testing.T) {
	roots, err := cryptopolicy.DeriveRoots([][]byte{[]byte("0123456789abcdef0123456789abcdef")})
	require.NoError(t, err)
	floor := featurelevel.NewFloor()

	h := &Host{
		hostID:     "host-floor-1",
		roots:      roots,
		floor:      floor,
		holder:     certholder.New(nil, roots.Pool(floor.Get())),
		clock:      clocktesting.NewFakeClock(time.Now()),
		log:        slog.New(slog.DiscardHandler),
		peerClient: peer.NewClient(peer.ClientConfig{}),
	}
	floor.Subscribe(h.applyCryptoFloor)

	_, err = h.issueSelfCert()
	require.NoError(t, err)
	algOf := func() ca.Algorithm {
		a, aErr := ca.CertAlgorithm(h.holder.Certificate().Leaf)
		require.NoError(t, aErr)
		return a
	}
	assert.Equal(t, ca.AlgorithmEd25519, algOf())

	// At the TrustPQ floor the host switches to ML-DSA-87 and reports the PQ level, while still trusting both roots
	floor.Observe(featurelevels.TrustPQ())
	assert.Equal(t, ca.AlgorithmMLDSA87, algOf())
	assert.Equal(t, featurelevels.PQ(), h.featureLevel())
	edLeaf := issueLeaf(t, roots.Primary(ca.AlgorithmEd25519))
	_, err = edLeaf.Verify(x509.VerifyOptions{Roots: h.holder.Roots(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.NoError(t, err)

	// At the PQ floor it stops trusting Ed25519
	floor.Observe(featurelevels.PQ())
	_, err = edLeaf.Verify(x509.VerifyOptions{Roots: h.holder.Roots(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.Error(t, err)
	pqLeaf := issueLeaf(t, roots.Primary(ca.AlgorithmMLDSA87))
	_, err = pqLeaf.Verify(x509.VerifyOptions{Roots: h.holder.Roots(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.NoError(t, err)

	// With forceLegacyCrypto the host reports the baseline level whatever it presents
	h.forceLegacyCrypto = true
	assert.Equal(t, components.FeatureLevel(0), h.featureLevel())
}

// issueLeaf issues a host certificate from signer
func issueLeaf(t *testing.T, signer *ca.CA) *x509.Certificate {
	t.Helper()
	priv, err := ca.GenerateKey(signer.Algorithm())
	require.NoError(t, err)
	der, err := signer.IssueWorkloadCert(ca.HostURI("other"), priv.Public(), time.Hour)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return leaf
}

func TestNewHostAlarmsPollInterval(t *testing.T) {
	psk := []byte("0123456789abcdef0123456789abcdef")

	tests := []struct {
		name string
		give time.Duration
		want time.Duration
	}{
		{
			name: "unset falls back to default",
			give: 0,
			want: defaultAlarmsPollInterval,
		},
		{
			name: "below minimum falls back to default",
			give: 50 * time.Millisecond,
			want: defaultAlarmsPollInterval,
		},
		{
			name: "minimum 100ms is preserved",
			give: 100 * time.Millisecond,
			want: 100 * time.Millisecond,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := []HostOption{
				WithAddress("127.0.0.1:1414"),
				WithStandaloneMemoryProvider(StandaloneMemoryProviderOptions{CleanupInterval: -1}),
				WithRuntimePSKs(psk),
			}
			if tc.give != 0 {
				opts = append(opts, WithAlarmsPollInterval(tc.give))
			}

			h, err := NewHost(opts...)
			require.NoError(t, err)
			t.Cleanup(func() {
				_ = h.actorProvider.Close()
			})

			assert.Equal(t, tc.want, h.alarmsPollInterval)
		})
	}
}
