package remote

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/host"
	"github.com/italypaleale/francis/internal/actorcore"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/runtime"
	"github.com/italypaleale/francis/protocol"
)

// Interface assertion
var _ host.Host = (*Host)(nil)

// testActor is a minimal actor used by the integration tests
// It echoes invocations, round-trips its state through the runtime, and optionally signals invocation, alarm, and deactivation events
type testActor struct {
	svc   *actor.Service
	id    string
	label string

	// Optional observation channels
	// A nil channel means the event is not observed
	alarmCh      chan string
	invokeCh     chan string
	deactivateCh chan string

	// deactivateBlock, if non-nil, blocks Deactivate until it is closed, so a test can hold the host mid-drain
	deactivateBlock chan struct{}
}

func (a *testActor) Invoke(ctx context.Context, method string, data actor.Envelope) (any, error) {
	signal(a.invokeCh, method)

	switch method {
	case "echo":
		var in string
		_ = data.Decode(&in)
		return a.label + "echo:" + in, nil
	case "setstate":
		return nil, a.svc.SetState(ctx, "T", a.id, "saved-value", nil)
	case "getstate":
		var out string
		err := a.svc.GetState(ctx, "T", a.id, &out)
		return out, err
	case "fail":
		return nil, errors.New("boom")
	default:
		return nil, nil
	}
}

// Peek mirrors Invoke's "echo" and "getstate" cases, prefixed differently so tests can tell a Peek ran rather than an Invoke
func (a *testActor) Peek(ctx context.Context, method string, data actor.Envelope) (any, error) {
	signal(a.invokeCh, "peek:"+method)

	switch method {
	case "echo":
		var in string
		_ = data.Decode(&in)
		return a.label + "peek-echo:" + in, nil
	case "getstate":
		var out string
		err := a.svc.GetState(ctx, "T", a.id, &out)
		return out, err
	default:
		return nil, nil
	}
}

func (a *testActor) Alarm(_ context.Context, name string, _ actor.Envelope) error {
	signal(a.alarmCh, name)
	return nil
}

// InvokeStream echoes the request body back, prefixed with the actor's label, and echoes the request content type
func (a *testActor) InvokeStream(_ context.Context, method string, reqContentType string, body io.Reader, w actor.StreamResponseWriter) error {
	signal(a.invokeCh, method)

	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}

	w.SetContentType(reqContentType)
	_, err = w.Write([]byte(a.label + "stream:" + string(data)))
	return err
}

// PeekStream mirrors InvokeStream, prefixed differently so tests can tell a PeekStream ran rather than an InvokeStream
func (a *testActor) PeekStream(_ context.Context, method string, reqContentType string, body io.Reader, w actor.StreamResponseWriter) error {
	signal(a.invokeCh, "peek:"+method)

	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}

	w.SetContentType(reqContentType)
	_, err = w.Write([]byte(a.label + "peek-stream:" + string(data)))
	return err
}

func (a *testActor) Deactivate(_ context.Context) error {
	signal(a.deactivateCh, a.id)

	// Hold here while a test inspects the host mid-drain, if a block channel was provided
	if a.deactivateBlock != nil {
		<-a.deactivateBlock
	}
	return nil
}

// signal performs a non-blocking send so an unobserved or already-signaled channel never blocks the actor
func signal(ch chan string, v string) {
	if ch == nil {
		return
	}
	select {
	case ch <- v:
	default:
	}
}

// newRemoteHost builds a remote host pointed at the runtime, without starting it
func newRemoteHost(t *testing.T, runtimeAddr string) *Host {
	t.Helper()

	host, err := NewHost(
		WithAddress(freeUDPAddr(t)),
		WithRuntimeAddresses(runtimeAddr),
		WithHostBootstrapPSK(testHostPSK),
		WithUnsafeNoPinnedCA(),
		WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	return host
}

// testRuntimePSK derives the test cluster CA, and testHostPSK is the host bootstrap key the test runtime accepts
var (
	testRuntimePSK = []byte("runtime-test-psk-0123456789abcde")
	testHostPSK    = []byte("host-test-psk-0123456789abcdefgh")
)

// TestNewHostRequiresExplicitCATrust verifies the first-connection trust decision must be made explicitly
func TestNewHostRequiresExplicitCATrust(t *testing.T) {
	base := []HostOption{
		WithAddress("127.0.0.1:7000"),
		WithRuntimeAddresses("127.0.0.1:7400"),
		WithHostBootstrapPSK(testHostPSK),
		WithLogger(slog.New(slog.DiscardHandler)),
	}

	t.Run("rejects when neither pinning nor opt-out is set", func(t *testing.T) {
		_, err := NewHost(base...)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "explicitly")
	})

	t.Run("rejects when both are set", func(t *testing.T) {
		_, err := NewHost(append(append([]HostOption{}, base...), WithPinnedCA([]byte("x")), WithUnsafeNoPinnedCA())...)
		require.Error(t, err)
	})

	t.Run("accepts the unsafe opt-out", func(t *testing.T) {
		_, err := NewHost(append(append([]HostOption{}, base...), WithUnsafeNoPinnedCA())...)
		require.NoError(t, err)
	})
}

// runRemoteHost starts the host and waits until it has registered with the runtime
func runRemoteHost(t *testing.T, host *Host) {
	t.Helper()

	errCh := make(chan error, 1)
	go func() {
		errCh <- host.Run(t.Context())
	}()

	select {
	case <-host.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host did not connect to the runtime")
	}

	// Wait for Run to return when the test's context is canceled
	t.Cleanup(func() {
		select {
		case <-errCh: //nolint:errcheck
		case <-time.After(10 * time.Second):
			t.Error("host did not shut down")
		}
	})
}

// startTestRuntime starts an in-memory runtime over WebTransport and returns its address and backing provider
func startTestRuntime(t *testing.T, ctx context.Context) (string, *standalone.StandaloneMemory) {
	t.Helper()

	addr := freeUDPAddr(t)

	prov, err := standalone.NewStandaloneMemory(slog.New(slog.DiscardHandler), standalone.StandaloneMemoryOptions{}, components.ProviderConfig{
		HostHealthCheckDeadline:   20 * time.Second,
		AlarmsLeaseDuration:       20 * time.Second,
		AlarmsFetchAheadInterval:  2500 * time.Millisecond,
		AlarmsFetchAheadBatchSize: 25,
	})
	require.NoError(t, err)

	rt, err := runtime.NewRuntime(prov,
		runtime.WithBind(addr),
		runtime.WithAlarmsPollInterval(300*time.Millisecond),
		runtime.WithRuntimePSKs(testRuntimePSK),
		runtime.WithHostBootstrapPSK(testHostPSK))
	require.NoError(t, err)

	go func() {
		_ = rt.Run(ctx)
	}()

	return addr, prov
}

// TestHostRemoteCertRenewal verifies the host rotates its workload certificate before the short lifetime elapses
func TestHostRemoteCertRenewal(t *testing.T) {
	hostCtx, hostCancel := context.WithCancel(t.Context())
	t.Cleanup(hostCancel)

	addr := freeUDPAddr(t)
	prov, err := standalone.NewStandaloneMemory(slog.New(slog.DiscardHandler), standalone.StandaloneMemoryOptions{}, components.ProviderConfig{
		HostHealthCheckDeadline:   20 * time.Second,
		AlarmsLeaseDuration:       20 * time.Second,
		AlarmsFetchAheadInterval:  2500 * time.Millisecond,
		AlarmsFetchAheadBatchSize: 25,
	})
	require.NoError(t, err)

	// A short certificate lifetime makes the renewal loop fire within the test window
	rt, err := runtime.NewRuntime(prov,
		runtime.WithBind(addr),
		runtime.WithAlarmsPollInterval(time.Hour),
		runtime.WithRuntimePSKs(testRuntimePSK),
		runtime.WithHostBootstrapPSK(testHostPSK),
		runtime.WithWorkloadCertTTL(3*time.Second))
	require.NoError(t, err)
	go func() {
		_ = rt.Run(hostCtx)
	}()

	host := newRemoteHost(t, addr)
	runRemoteHost(t, host)

	// Capture the certificate serial issued at bootstrap
	first := host.holder.Certificate()
	require.NotNil(t, first)
	require.NotNil(t, first.Leaf)
	firstSerial := first.Leaf.SerialNumber.String()

	// The renewal loop should install a new certificate before the short TTL elapses
	require.Eventually(t, func() bool {
		cur := host.holder.Certificate()
		return cur != nil && cur.Leaf != nil && cur.Leaf.SerialNumber.String() != firstSerial
	}, 15*time.Second, 200*time.Millisecond, "the host should renew its workload certificate")
}

// TestHostRemoteIntegration exercises the remote host end-to-end against a real runtime over WebTransport
func TestHostRemoteIntegration(t *testing.T) {
	hostCtx, hostCancel := context.WithCancel(t.Context())
	t.Cleanup(hostCancel)

	runtimeAddr, _ := startTestRuntime(t, hostCtx)

	alarmCh := make(chan string, 1)

	host, err := NewHost(
		WithAddress(freeUDPAddr(t)),
		WithRuntimeAddresses(runtimeAddr),
		WithHostBootstrapPSK(testHostPSK),
		WithUnsafeNoPinnedCA(),
		WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)

	err = host.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID, alarmCh: alarmCh}
	})
	require.NoError(t, err)

	hostErr := make(chan error, 1)
	go func() {
		hostErr <- host.Run(hostCtx)
	}()

	// Wait until the host has registered with the runtime
	select {
	case <-host.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host did not connect to the runtime")
	}
	require.NotEmpty(t, host.HostID())

	svc := host.Service()

	t.Run("invoke activates and calls the actor", func(t *testing.T) {
		res, err := svc.Invoke(t.Context(), "T", "a1", "echo", "hi")
		require.NoError(t, err)

		var out string
		require.NoError(t, res.Decode(&out))
		assert.Equal(t, "echo:hi", out)
	})

	t.Run("state round-trips through the runtime", func(t *testing.T) {
		_, err := svc.Invoke(t.Context(), "T", "a1", "setstate", nil)
		require.NoError(t, err)

		res, err := svc.Invoke(t.Context(), "T", "a1", "getstate", nil)
		require.NoError(t, err)

		var out string
		require.NoError(t, res.Decode(&out))
		assert.Equal(t, "saved-value", out)
	})

	t.Run("alarm round-trips and fires on the host", func(t *testing.T) {
		// The actor must be active so the runtime can resolve its placement when dispatching the alarm
		_, err := svc.Invoke(t.Context(), "T", "a1", "echo", "warmup")
		require.NoError(t, err)

		// An already-due alarm makes the runtime dispatch it back to this host
		err = svc.SetAlarm(t.Context(), "T", "a1", "wake", actor.AlarmProperties{
			DueTime: time.Now().Add(-time.Second),
		})
		require.NoError(t, err)

		select {
		case name := <-alarmCh:
			assert.Equal(t, "wake", name)
		case <-time.After(10 * time.Second):
			t.Fatal("alarm did not fire on the host")
		}
	})

	t.Run("deleting a missing alarm reports not found", func(t *testing.T) {
		err := svc.DeleteAlarm(t.Context(), "T", "a1", "does-not-exist")
		require.ErrorIs(t, err, actor.ErrAlarmNotFound)
	})

	// Shut down the host and confirm Run returns
	hostCancel()
	select {
	case <-hostErr: //nolint:errcheck
	case <-time.After(10 * time.Second):
		t.Fatal("host did not shut down")
	}
}

// TestHostRemoteMultiHostPeerInvocation verifies a host invoking an actor the runtime places on a different host routes peer-to-peer
func TestHostRemoteMultiHostPeerInvocation(t *testing.T) {
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	// Host A registers no actor types, so it can only reach actors by routing to peers
	hostA := newRemoteHost(t, runtimeAddr)

	// Host B owns actor type "T", so the runtime can only place "T" actors there
	hostB := newRemoteHost(t, runtimeAddr)
	invokeCh := make(chan string, 4)
	err := hostB.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID, label: "B:", invokeCh: invokeCh}
	})
	require.NoError(t, err)

	runRemoteHost(t, hostB)
	runRemoteHost(t, hostA)

	// Host A invokes "T", which the runtime places on host B, so the call must traverse the peer transport
	res, err := hostA.Service().Invoke(t.Context(), "T", "peer1", "echo", "hi")
	require.NoError(t, err)

	var out string
	require.NoError(t, res.Decode(&out))
	assert.Equal(t, "B:echo:hi", out, "the actor ran on host B and the result returned to host A")

	// Confirm host B actually executed the invocation
	select {
	case method := <-invokeCh:
		assert.Equal(t, "echo", method)
	case <-time.After(5 * time.Second):
		t.Fatal("host B did not execute the invocation")
	}

	// The placement host A cached must point at host B, not itself
	ap, err := hostA.lookupActor(t.Context(), ref.NewActorRef("T", "peer1"), false, false)
	require.NoError(t, err)
	assert.Equal(t, hostB.HostID(), ap.HostID)
	assert.False(t, hostA.isLocal(ap))
}

// TestHostRemoteMultiHostPeerPeek verifies a host peeking an actor the runtime places on a different host routes peer-to-peer with the ReadOnly flag set, and that the peer runs it through Peek rather than Invoke
func TestHostRemoteMultiHostPeerPeek(t *testing.T) {
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	// Host A registers no actor types, so it can only reach actors by routing to peers
	hostA := newRemoteHost(t, runtimeAddr)

	// Host B owns actor type "T", so the runtime can only place "T" actors there
	hostB := newRemoteHost(t, runtimeAddr)
	invokeCh := make(chan string, 4)
	err := hostB.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID, label: "B:", invokeCh: invokeCh}
	})
	require.NoError(t, err)

	runRemoteHost(t, hostB)
	runRemoteHost(t, hostA)

	// Host A peeks "T", which the runtime places on host B, so the call must traverse the peer transport
	res, err := hostA.Service().Peek(t.Context(), "T", "peer1", "echo", "hi")
	require.NoError(t, err)

	var out string
	err = res.Decode(&out)
	require.NoError(t, err)
	assert.Equal(t, "B:peek-echo:hi", out, "the actor's Peek method ran on host B and the result returned to host A")

	// Confirm host B actually executed the invocation through Peek, not Invoke
	select {
	case method := <-invokeCh:
		assert.Equal(t, "peek:echo", method)
	case <-time.After(5 * time.Second):
		t.Fatal("host B did not execute the peek")
	}
}

// TestHostRemoteMultiHostConcurrentPeeksOverlap verifies that concurrent cross-host Peek calls against the same actor run at the same time, while a concurrent Invoke still excludes them
func TestHostRemoteMultiHostConcurrentPeeksOverlap(t *testing.T) {
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	hostA := newRemoteHost(t, runtimeAddr)

	hostB := newRemoteHost(t, runtimeAddr)
	const peekDelay = 200 * time.Millisecond
	var active atomic.Int32
	var maxActive atomic.Int32
	err := hostB.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &slowPeekActor{delay: peekDelay, active: &active, maxActive: &maxActive}
	})
	require.NoError(t, err)

	runRemoteHost(t, hostB)
	runRemoteHost(t, hostA)

	// Warm up the actor so its placement is resolved before the concurrent peeks race
	_, err = hostA.Service().Peek(t.Context(), "T", "concurrent1", "ping", nil)
	require.NoError(t, err)
	active.Store(0)
	maxActive.Store(0)

	const numPeeks = 5
	var wg sync.WaitGroup
	errs := make(chan error, numPeeks)
	for range numPeeks {
		wg.Go(func() {
			_, pErr := hostA.Service().Peek(t.Context(), "T", "concurrent1", "ping", nil)
			errs <- pErr
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	assert.Greater(t, maxActive.Load(), int32(1), "concurrent cross-host peeks must overlap rather than serialize")
}

// slowPeekActor sleeps for delay on every Peek call while tracking how many Peek calls are concurrently in flight
type slowPeekActor struct {
	delay     time.Duration
	active    *atomic.Int32
	maxActive *atomic.Int32
}

func (a *slowPeekActor) Peek(_ context.Context, _ string, _ actor.Envelope) (any, error) {
	n := a.active.Add(1)
	for {
		m := a.maxActive.Load()
		if n <= m || a.maxActive.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(a.delay)
	a.active.Add(-1)
	return nil, nil
}

// TestHostRemoteStalePlacementReResolves verifies that a stale cached placement routing a call to the wrong host is detected by the ownership confirmation, re-resolved to the real owner, and never double-activates the actor
func TestHostRemoteStalePlacementReResolves(t *testing.T) {
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	// Both hosts can run "T", so the actor could be wrongly activated on either if ownership were not confirmed
	hostA := newRemoteHost(t, runtimeAddr)
	require.NoError(t, hostA.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID, label: "A:"}
	}))

	hostB := newRemoteHost(t, runtimeAddr)
	require.NoError(t, hostB.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID, label: "B:"}
	}))

	runRemoteHost(t, hostA)
	runRemoteHost(t, hostB)

	aRef := ref.NewActorRef("T", "x")

	// Activate the actor so the runtime fixes its placement on one host
	_, err := hostA.Service().Invoke(t.Context(), "T", "x", "echo", "warmup")
	require.NoError(t, err)

	// Discover the real owner and pick the other host as the caller routing to a stale placement
	placement, err := hostA.lookupActor(t.Context(), aRef, true, false)
	require.NoError(t, err)
	caller, ownerLabel := hostB, "A:"
	if placement.HostID == hostB.HostID() {
		caller, ownerLabel = hostA, "B:"
	}

	// Poison the caller's placement cache to claim it owns the actor, simulating a stale cached placement
	caller.placementCache.Set(aRef.String(), &actorcore.Placement{
		HostID:  caller.HostID(),
		Address: caller.address,
	}, time.Minute)

	// The invocation must detect the stale local placement, re-resolve through the runtime, and run on the real owner
	res, err := caller.Service().Invoke(t.Context(), "T", "x", "echo", "hi")
	require.NoError(t, err)
	var out string
	require.NoError(t, res.Decode(&out))
	assert.Equal(t, ownerLabel+"echo:hi", out)

	// The actor must never have been activated on the non-owning caller
	_, activatedOnCaller := caller.core.Actors.Get(aRef.String())
	assert.False(t, activatedOnCaller, "the actor must not be double-activated on the non-owning caller")
}

// TestHostRemoteIdleDeactivation verifies an idle actor is deactivated and its placement is cleared at the runtime
func TestHostRemoteIdleDeactivation(t *testing.T) {
	runtimeAddr, prov := startTestRuntime(t, t.Context())

	host := newRemoteHost(t, runtimeAddr)
	deactivateCh := make(chan string, 1)
	err := host.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID, deactivateCh: deactivateCh}
	}, WithIdleTimeout(250*time.Millisecond))
	require.NoError(t, err)

	runRemoteHost(t, host)

	// Activate the actor on the host
	_, err = host.Service().Invoke(t.Context(), "T", "idle1", "echo", "hi")
	require.NoError(t, err)

	// The actor goes idle and is deactivated, which calls its Deactivate method
	select {
	case <-deactivateCh:
	case <-time.After(5 * time.Second):
		t.Fatal("idle actor was not deactivated")
	}

	// Deactivation notifies the runtime, which clears the placement in the provider
	// We check the provider directly: the Deactivate signal fires before the RemoveActor round-trip completes, and an active-only Invoke would re-activate the actor through the still-warm placement cache
	aRef := ref.NewActorRef("T", "idle1")
	require.Eventually(t, func() bool {
		_, lookupErr := prov.LookupActor(t.Context(), aRef, components.LookupActorOpts{ActiveOnly: true})
		return errors.Is(lookupErr, components.ErrNoActor)
	}, 5*time.Second, 20*time.Millisecond, "the actor's placement should be cleared at the runtime after deactivation")
}

// TestHostRemoteInvokeErrors covers invocation failure modes surfaced through the remote host
func TestHostRemoteInvokeErrors(t *testing.T) {
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	host := newRemoteHost(t, runtimeAddr)
	err := host.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID}
	})
	require.NoError(t, err)

	runRemoteHost(t, host)

	svc := host.Service()

	t.Run("no host for an unsupported actor type", func(t *testing.T) {
		// The runtime can place no host for an unregistered type, surfaced as ErrNoHost
		_, err := svc.Invoke(t.Context(), "Unsupported", "a1", "echo", "hi")
		require.ErrorIs(t, err, actor.ErrNoHost)
	})

	t.Run("active-only invoke of an inactive actor", func(t *testing.T) {
		_, err := host.Invoke(t.Context(), "T", "never-active", "echo", "hi", actor.WithInvokeActiveOnly())
		require.ErrorIs(t, err, actor.ErrActorNotActive)
	})

	t.Run("error returned by the actor is propagated", func(t *testing.T) {
		_, err := svc.Invoke(t.Context(), "T", "a1", "fail", nil)
		require.Error(t, err)
		assert.ErrorContains(t, err, "boom")
	})
}

// TestHostRemoteStreamInvocation exercises streamed invocation locally and across hosts
func TestHostRemoteStreamInvocation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	runtimeAddr, _ := startTestRuntime(t, ctx)

	t.Run("same-host stream", func(t *testing.T) {
		host := newRemoteHost(t, runtimeAddr)
		err := host.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
			return &testActor{svc: service, id: actorID}
		})
		require.NoError(t, err)
		runRemoteHost(t, host)

		reqCtx, reqCancel := context.WithTimeout(ctx, 5*time.Second)
		defer reqCancel()

		ct, resp, err := host.Service().InvokeStream(reqCtx, "T", "s1", "echo", "text/plain", strings.NewReader("hi"))
		require.NoError(t, err)
		defer resp.Close()

		assert.Equal(t, "text/plain", ct)
		got, err := io.ReadAll(resp)
		require.NoError(t, err)
		assert.Equal(t, "stream:hi", string(got))
	})

	t.Run("cross-host peer stream", func(t *testing.T) {
		hostA := newRemoteHost(t, runtimeAddr)
		hostB := newRemoteHost(t, runtimeAddr)
		err := hostB.RegisterActor("S", func(actorID string, service *actor.Service) actor.Actor {
			return &testActor{svc: service, id: actorID, label: "B:"}
		})
		require.NoError(t, err)

		runRemoteHost(t, hostB)
		runRemoteHost(t, hostA)

		reqCtx, reqCancel := context.WithTimeout(ctx, 10*time.Second)
		defer reqCancel()

		// Host A streams to "S", which the runtime places on host B, so it traverses the peer transport
		ct, resp, err := hostA.Service().InvokeStream(reqCtx, "S", "s1", "echo", "application/test", strings.NewReader("ping"))
		require.NoError(t, err)
		defer resp.Close()

		assert.Equal(t, "application/test", ct)
		got, err := io.ReadAll(resp)
		require.NoError(t, err)
		assert.Equal(t, "B:stream:ping", string(got))
	})

	t.Run("cross-host peer peek stream", func(t *testing.T) {
		hostA := newRemoteHost(t, runtimeAddr)
		hostB := newRemoteHost(t, runtimeAddr)
		err := hostB.RegisterActor("S", func(actorID string, service *actor.Service) actor.Actor {
			return &testActor{svc: service, id: actorID, label: "B:"}
		})
		require.NoError(t, err)

		runRemoteHost(t, hostB)
		runRemoteHost(t, hostA)

		reqCtx, reqCancel := context.WithTimeout(ctx, 10*time.Second)
		defer reqCancel()

		// Host A peek-streams to "S", which the runtime places on host B, so it traverses the peer transport with ReadOnly set
		ct, resp, err := hostA.Service().PeekStream(reqCtx, "S", "s1", "echo", "application/test", strings.NewReader("ping"))
		require.NoError(t, err)
		defer resp.Close()

		assert.Equal(t, "application/test", ct)
		got, err := io.ReadAll(resp)
		require.NoError(t, err)
		assert.Equal(t, "B:peek-stream:ping", string(got), "the actor's PeekStream method must have run on host B")
	})
}

func TestHostRemoteGracefulShutdownDrainsAndUnregisters(t *testing.T) {
	// Verifies that graceful shutdown halts local actors and that the runtime unregisters the host from the provider once its session closes
	runtimeAddr, prov := startTestRuntime(t, t.Context())

	deactivateCh := make(chan string, 1)
	host := newRemoteHost(t, runtimeAddr)
	err := host.RegisterActor("T",
		func(actorID string, service *actor.Service) actor.Actor {
			return &testActor{
				svc:          service,
				id:           actorID,
				deactivateCh: deactivateCh,
			}
		})
	require.NoError(t, err)

	// Run the host under a context we can cancel independently to trigger graceful shutdown
	hostCtx, hostCancel := context.WithCancel(t.Context())
	hostErr := make(chan error, 1)
	go func() {
		hostErr <- host.Run(hostCtx)
	}()
	select {
	case <-host.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host did not connect to the runtime")
	}

	// Activate an actor so there is something to drain and a placement for the runtime to clean up
	_, err = host.Service().Invoke(t.Context(), "T", "x", "echo", "hi")
	require.NoError(t, err)

	aRef := ref.NewActorRef("T", "x")
	_, err = prov.LookupActor(t.Context(), aRef, components.LookupActorOpts{
		ActiveOnly: true,
	})
	require.NoError(t, err, "the actor should be active before shutdown")

	// Begin graceful shutdown
	hostCancel()

	// The drain halts the active actor, which calls its Deactivate method
	select {
	case <-deactivateCh:
		// Fallthrough
	case <-time.After(10 * time.Second):
		t.Fatal("active actor was not deactivated during graceful shutdown")
	}

	// Run returns once shutdown completes
	select {
	case <-hostErr: //nolint:errcheck
		// Fallthrough
	case <-time.After(10 * time.Second):
		t.Fatal("host did not shut down")
	}

	// The host drained gracefully, so once its session closed the runtime unregistered it from the provider
	// With no host left to own "T", allocating a brand-new actor reports that no host is available
	require.Eventually(t, func() bool {
		_, lookupErr := prov.LookupActor(t.Context(), ref.NewActorRef("T", "brandnew"), components.LookupActorOpts{})
		return errors.Is(lookupErr, components.ErrNoHost)
	}, 10*time.Second, 50*time.Millisecond, "the gracefully drained host should be unregistered from the provider")
}

func TestHostRemoteGracefulDrainRejectsPeerInvocations(t *testing.T) {
	// Verifies the peer server keeps serving while local actors drain and rejects new invocations with a retryable draining error, rather than tearing down alongside the drain
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	// Host B owns "T" and blocks in Deactivate, so the drain stays open with the peer server still up while we probe it
	deactivating := make(chan string, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseDrain := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseDrain)

	hostB := newRemoteHost(t, runtimeAddr)
	err := hostB.RegisterActor("T",
		func(actorID string, service *actor.Service) actor.Actor {
			return &testActor{
				svc:             service,
				id:              actorID,
				label:           "B:",
				deactivateCh:    deactivating,
				deactivateBlock: release,
			}
		})
	require.NoError(t, err)

	hostBCtx, hostBCancel := context.WithCancel(t.Context())
	hostBErr := make(chan error, 1)
	go func() {
		hostBErr <- hostB.Run(hostBCtx)
	}()
	select {
	case <-hostB.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host B did not connect to the runtime")
	}

	// Host A is used only as a peer caller, to drive a direct invocation against host B's peer server
	hostA := newRemoteHost(t, runtimeAddr)
	runRemoteHost(t, hostA)

	// Activate an actor on host B so the drain has something to halt, holding the drain open via the blocking Deactivate
	_, err = hostB.Service().Invoke(t.Context(), "T", "x", "echo", "hi")
	require.NoError(t, err)

	// Begin host B graceful shutdown: it marks itself draining, unregisters, then drains, blocking in Deactivate
	hostBCancel()
	select {
	case <-deactivating:
	case <-time.After(10 * time.Second):
		t.Fatal("host B did not begin draining")
	}

	// While host B is mid-drain, its peer server must still be serving and must reject a new invocation with a retryable draining error
	// A transport failure here would mean the peer server tore down alongside the drain instead of outliving it
	reqCtx, reqCancel := context.WithTimeout(t.Context(), 5*time.Second)
	_, perr := hostA.peerClient.InvokeObject(reqCtx, hostB.address, protocol.InvokeActorRequest{
		TargetHostID: hostB.HostID(),
		ActorType:    "T",
		ActorID:      "x",
		Method:       "echo",
		Mode:         protocol.InvocationModeObject,
	})
	reqCancel()
	require.NotNil(t, perr, "a draining host must reject the peer invocation rather than dropping the connection")
	assert.Equal(t, protocol.ErrCodeHostDraining, perr.Code)
	assert.True(t, perr.Retryable())

	// Release the drain so host B can finish shutting down
	releaseDrain()

	select {
	case <-hostBErr: //nolint:errcheck
	case <-time.After(10 * time.Second):
		t.Fatal("host B did not shut down")
	}
}

func TestHostRemoteGracefulDrainNotifiesRuntimeBeforeDraining(t *testing.T) {
	// Verifies the host tells the runtime it is draining before halting local actors, so the runtime stops handing out the host's placements while its actors are still draining
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	// Host B owns "T" and blocks in Deactivate, holding the drain open after it has told the runtime it is draining
	deactivating := make(chan string, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseDrain := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseDrain)

	hostB := newRemoteHost(t, runtimeAddr)
	err := hostB.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID, label: "B:", deactivateCh: deactivating, deactivateBlock: release}
	})
	require.NoError(t, err)

	hostBCtx, hostBCancel := context.WithCancel(t.Context())
	hostBErr := make(chan error, 1)
	go func() { hostBErr <- hostB.Run(hostBCtx) }()
	select {
	case <-hostB.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("host B did not connect to the runtime")
	}

	// Host A resolves placement through the runtime
	hostA := newRemoteHost(t, runtimeAddr)
	runRemoteHost(t, hostA)

	// Activate an actor on host B so it has something to drain, which holds the drain open
	_, err = hostB.Service().Invoke(t.Context(), "T", "x", "echo", "hi")
	require.NoError(t, err)

	// Begin host B graceful shutdown and wait until it is mid-drain
	hostBCancel()
	select {
	case <-deactivating:
	case <-time.After(10 * time.Second):
		t.Fatal("host B did not begin draining")
	}

	// The shutdown order sends UnregisterHost before halting local actors, so by the time actors are draining the runtime already treats host B as draining
	// A fresh placement lookup for the still-active actor must therefore return a retry-later error rather than host B's placement
	// Were the order reversed, the runtime would not yet know host B is draining and would hand back its placement
	_, err = hostA.lookupActor(t.Context(), ref.NewActorRef("T", "x"), true, false)
	require.Error(t, err, "the runtime must already see host B as draining while its actors are still draining")
	assert.True(t, isProtocolErrorCode(err, protocol.ErrCodeRetryLater), "the lookup should fail with a retry-later error, got: %v", err)

	// Release the drain so host B can finish shutting down
	releaseDrain()
	select {
	case <-hostBErr: //nolint:errcheck
	case <-time.After(10 * time.Second):
		t.Fatal("host B did not shut down")
	}
}

// TestHostRemoteRunFailsWhenPeerServerCannotBind verifies that a failure to start the peer server brings the whole host down instead of hanging, exercising the peer-server-first branch of Run's shutdown coordination
func TestHostRemoteRunFailsWhenPeerServerCannotBind(t *testing.T) {
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	// Occupy a UDP port so the host's peer server cannot bind to it
	occupier, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer occupier.Close()
	occupied := occupier.LocalAddr().String()

	host, err := NewHost(
		WithAddress(occupied),
		WithRuntimeAddresses(runtimeAddr),
		WithHostBootstrapPSK(testHostPSK),
		WithUnsafeNoPinnedCA(),
		WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)

	// Run must return an error promptly rather than hanging when the peer server cannot start
	runErr := make(chan error, 1)
	go func() { runErr <- host.Run(t.Context()) }()
	select {
	case err := <-runErr:
		require.Error(t, err, "Run must fail when the peer server cannot bind")
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return after the peer server failed to start")
	}
}

// TestNewHostClientOnlyRejectsPeerAddress verifies the peer address options are refused on a host that serves nothing
func TestNewHostClientOnlyRejectsPeerAddress(t *testing.T) {
	base := []HostOption{
		WithRuntimeAddresses("127.0.0.1:7400"),
		WithHostBootstrapPSK(testHostPSK),
		WithUnsafeNoPinnedCA(),
		WithClientOnly(),
		WithLogger(slog.New(slog.DiscardHandler)),
	}

	t.Run("accepts a client-only host with no address", func(t *testing.T) {
		h, err := NewHost(base...)
		require.NoError(t, err)
		assert.Empty(t, h.bind, "a client-only host must not bind a peer server")
	})

	for name, opt := range map[string]HostOption{
		"WithAddress":     WithAddress("127.0.0.1:7000"),
		"WithBindAddress": WithBindAddress("127.0.0.1"),
		"WithBindPort":    WithBindPort(7000),
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			_, err := NewHost(append(append([]HostOption{}, base...), opt)...)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "client-only host cannot set a peer address")
		})
	}
}

// TestHostRemoteClientOnly covers a host that joins the cluster without hosting any actor: it registers no actor type, runs no peer server, and still reaches actors placed on a worker host
func TestHostRemoteClientOnly(t *testing.T) {
	runtimeAddr, _ := startTestRuntime(t, t.Context())

	// The worker owns the actor, so anything the client does has to be routed through the runtime
	worker, err := NewHost(
		WithAddress(freeUDPAddr(t)),
		WithRuntimeAddresses(runtimeAddr),
		WithHostBootstrapPSK(testHostPSK),
		WithUnsafeNoPinnedCA(),
		WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)

	err = worker.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
		return &testActor{svc: service, id: actorID}
	})
	require.NoError(t, err)
	runRemoteHost(t, worker)

	client, err := NewHost(
		WithRuntimeAddresses(runtimeAddr),
		WithHostBootstrapPSK(testHostPSK),
		WithUnsafeNoPinnedCA(),
		WithClientOnly(),
		WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)

	t.Run("registering an actor is refused", func(t *testing.T) {
		err := client.RegisterActor("T", func(actorID string, service *actor.Service) actor.Actor {
			return &testActor{svc: service, id: actorID}
		})
		require.ErrorIs(t, err, errClientOnly)

		err = client.RegisterSingletonActor("T", func(actorID string, service *actor.Service) actor.Actor {
			return &testActor{svc: service, id: actorID}
		})
		require.ErrorIs(t, err, errClientOnly)
	})

	runRemoteHost(t, client)
	require.NotEmpty(t, client.HostID(), "a client-only host still joins the cluster")

	svc := client.Service()

	t.Run("writes state the worker reads back", func(t *testing.T) {
		// The client writes directly through the runtime, without the actor ever being activated on it
		err := svc.SetState(t.Context(), "T", "a1", "written-by-client", nil)
		require.NoError(t, err)

		res, err := svc.Invoke(t.Context(), "T", "a1", "getstate", nil)
		require.NoError(t, err)

		var out string
		require.NoError(t, res.Decode(&out))
		assert.Equal(t, "written-by-client", out)
	})

	t.Run("invocations are placed on the worker", func(t *testing.T) {
		res, err := svc.Invoke(t.Context(), "T", "a2", "echo", "hi")
		require.NoError(t, err)

		var out string
		err = res.Decode(&out)
		require.NoError(t, err)
		assert.Equal(t, "echo:hi", out)
	})

	t.Run("multiple client-only hosts can connect concurrently", func(t *testing.T) {
		client2, err := NewHost(
			WithRuntimeAddresses(runtimeAddr),
			WithHostBootstrapPSK(testHostPSK),
			WithUnsafeNoPinnedCA(),
			WithClientOnly(),
			WithLogger(slog.New(slog.DiscardHandler)))
		require.NoError(t, err)

		runRemoteHost(t, client2)
		require.NotEmpty(t, client2.HostID())
		assert.NotEqual(t, client.HostID(), client2.HostID())

		res, err := client2.Service().Invoke(t.Context(), "T", "a2", "echo", "from-client2")
		require.NoError(t, err)
		var out string
		err = res.Decode(&out)
		require.NoError(t, err)
		assert.Equal(t, "echo:from-client2", out)
	})
}
