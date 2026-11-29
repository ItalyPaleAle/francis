package certholder

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/italypaleale/francis/internal/tls/ca"
)

func TestRunRenewalRotatesAtMidpointAndRetriesOnError(t *testing.T) {
	root, err := ca.DeriveCA([]byte("0123456789abcdef0123456789abcdef"))
	require.NoError(t, err)
	pool := ca.NewCertPool([]*ca.CA{root})

	mint := func(ttl time.Duration, now time.Time) (*tls.Certificate, time.Time) {
		pub, priv, genErr := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, genErr)
		der, issErr := root.IssueWorkloadCert(ca.HostURI("h1"), pub, ttl)
		require.NoError(t, issErr)
		leaf, pErr := x509.ParseCertificate(der)
		require.NoError(t, pErr)
		return &tls.Certificate{
			Certificate: [][]byte{der},
			PrivateKey:  priv,
			Leaf:        leaf,
		}, now.Add(ttl)
	}

	now := time.Now()
	clk := clocktesting.NewFakeClock(now)
	initialCert, initialExp := mint(24*time.Hour, now)
	holder := New(initialCert, pool)
	initialSerial := holder.Certificate().Leaf.SerialNumber

	var rotated atomic.Int32
	var failNext atomic.Bool
	failNext.Store(true)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- RunRenewal(ctx, clk, slog.New(slog.DiscardHandler), initialExp, func(context.Context) (time.Time, error) {
			if failNext.CompareAndSwap(true, false) {
				return time.Time{}, errors.New("transient entropy error")
			}
			nextCert, nextExp := mint(24*time.Hour, clk.Now())
			holder.SetCertificate(nextCert)
			rotated.Add(1)
			return nextExp, nil
		})
	}()

	require.Eventually(t, clk.HasWaiters, time.Second, 5*time.Millisecond)

	// Step to the 12h midpoint: first attempt fails, then schedules a 1m retry
	clk.Step(12 * time.Hour)
	require.Eventually(t, func() bool {
		return !failNext.Load() && clk.HasWaiters()
	}, time.Second, 5*time.Millisecond)
	assert.Equal(t, initialSerial, holder.Certificate().Leaf.SerialNumber)

	// Step 1m to trigger the retry, which installs a fresh certificate
	clk.Step(time.Minute)
	require.Eventually(t, func() bool {
		return rotated.Load() == 1
	}, time.Second, 5*time.Millisecond)
	assert.NotEqual(t, initialSerial, holder.Certificate().Leaf.SerialNumber)

	srvCert, err := holder.GetCertificate(nil)
	require.NoError(t, err)
	cliCert, err := holder.GetClientCertificate(nil)
	require.NoError(t, err)
	assert.Equal(t, srvCert.Leaf.SerialNumber, cliCert.Leaf.SerialNumber)

	cancel()
	runErr := <-done
	require.NoError(t, runErr)
}
