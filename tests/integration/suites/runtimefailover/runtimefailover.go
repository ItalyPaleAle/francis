//go:build integration

// Package runtimefailover verifies that on the remote topology the cluster survives losing a runtime replica: hosts roll over to a surviving replica and actor state owned by the shared store carries across the outage
//
// The host failover scenarios stop hosts while the runtime keeps running, while this exercises the opposite axis, where part of the control plane goes down and the hosts must continue against what remains
package runtimefailover

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/internal/actorcore"
	"github.com/italypaleale/francis/tests/integration/framework"
	"github.com/italypaleale/francis/tests/integration/framework/cluster"
	frameworkhost "github.com/italypaleale/francis/tests/integration/framework/process/host"
	"github.com/italypaleale/francis/tests/integration/framework/process/provider"
	"github.com/italypaleale/francis/tests/integration/suite"
	"github.com/italypaleale/francis/tests/integration/suites/shared"
)

// variants is the set of provider backends whose store two runtime replicas can share
// An outage test rebuilds nothing, but both replicas must read and write the same store, which the in-memory standalone provider cannot do, so it is excluded
var variants = []provider.Variant{provider.SQLite, provider.Postgres}

// Register the runtime-replica-failover scenario for every shareable-store variant
// It is meaningful only on the remote topology, where standalone runtimes own the provider the hosts depend on
func init() {
	for _, v := range variants {
		suite.Register(&runtimeFailover{variant: v})
		suite.Register(&runtimeDrainFailover{variant: v})
	}
}

// runtimeFailover places an actor, stops one of two runtime replicas, and verifies the host keeps serving the actor with its state intact through the surviving replica
type runtimeFailover struct {
	variant provider.Variant

	cluster *cluster.Cluster
}

func (s *runtimeFailover) Name() string {
	return "runtimefailover/remote/" + string(s.variant)
}

func (s *runtimeFailover) Setup(t *testing.T) []framework.Option {
	// Two runtime replicas share one store, and a single host keeps every invocation local so the test isolates host-to-runtime rollover from cross-host routing
	s.cluster = cluster.New(t, cluster.Options{
		Kind:            cluster.Remote,
		Variant:         s.variant,
		Hosts:           1,
		RuntimeReplicas: 2,
		Actors:          []frameworkhost.ActorReg{shared.ProbeReg(actorcore.WithIdleTimeout(time.Minute))},
	})
	return []framework.Option{
		framework.WithProcesses(s.cluster.Processes()...),
	}
}

func (s *runtimeFailover) Run(t *testing.T) {
	ctx := t.Context()
	actorID := "runtime-failover-" + string(s.variant)

	// Place the actor and persist some state through whichever replica the host is using
	env, err := s.cluster.Service(0).Invoke(ctx, shared.ProbeActorType, actorID, shared.ProbeMethodIncrement, nil)
	require.NoError(t, err)
	var out shared.ProbeState
	require.NoError(t, env.Decode(&out))
	require.Equal(t, int64(1), out.N)

	// Take one replica offline
	// The surviving replica still owns the same shared store
	s.cluster.Runtime(0).Stop(t)

	// The host keeps serving the actor: if it was using the stopped replica it rolls over to the survivor with backoff, so retry until a call lands again
	// Get is read-only, so a request the client retries across the rollover cannot inflate the counter, and the value confirms the pre-outage state carried over
	require.Eventually(t, func() bool {
		e, rErr := s.cluster.Service(0).Invoke(ctx, shared.ProbeActorType, actorID, shared.ProbeMethodGet, nil)
		if rErr != nil {
			return false
		}
		return e.Decode(&out) == nil
	}, 60*time.Second, 500*time.Millisecond, "the host should keep serving the actor through the surviving runtime replica")
	assert.Equal(t, int64(1), out.N, "actor state should survive a runtime replica outage")

	// New work persists on top of the survived state, proving the surviving replica is fully functional
	// Retry until one lands, asserting the counter only grew, since a write retried across the rollover may already have been applied
	var got int64
	require.Eventually(t, func() bool {
		e, rErr := s.cluster.Service(0).Invoke(ctx, shared.ProbeActorType, actorID, shared.ProbeMethodIncrement, nil)
		if rErr != nil {
			return false
		}
		var st shared.ProbeState
		if e.Decode(&st) != nil {
			return false
		}
		got = st.N
		return true
	}, 60*time.Second, 500*time.Millisecond, "the surviving replica should accept new work")
	assert.Greater(t, got, int64(1), "a post-outage increment should persist on top of the survived state")
}

const drainGuardActorType = "drain-guard"

type drainGuardActor struct {
	svc      *actor.Service
	scenario *runtimeDrainFailover
}

func (a *drainGuardActor) Invoke(ctx context.Context, method string, _ actor.Envelope) (any, error) {
	concurrent := a.scenario.inFlight.Add(1)
	if concurrent > 1 {
		a.scenario.overlapped.Store(true)
	}
	defer a.scenario.inFlight.Add(-1)

	switch method {
	case "place", "ping":
		return shared.HostLabel(a.svc), nil
	case "hold":
		a.scenario.turnEnteredOnce.Do(func() {
			close(a.scenario.turnEntered)
		})
		select {
		case <-actor.HaltingFromContext(ctx):
			a.scenario.haltingObservedOnce.Do(func() {
				close(a.scenario.haltingObserved)
			})
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case <-a.scenario.releaseTurn:
			return shared.HostLabel(a.svc), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	default:
		return nil, fmt.Errorf("unknown method %q", method)
	}
}

// runtimeDrainFailover verifies that stopping a runtime replica while a connected remote host is mid-drain does not cascade-delete active placements or allow a second host to activate the actor concurrently
type runtimeDrainFailover struct {
	variant provider.Variant

	cluster             *cluster.Cluster
	inFlight            atomic.Int32
	overlapped          atomic.Bool
	turnEntered         chan struct{}
	turnEnteredOnce     sync.Once
	haltingObserved     chan struct{}
	haltingObservedOnce sync.Once
	releaseTurn         chan struct{}
}

func (s *runtimeDrainFailover) Name() string {
	return "runtimefailover-drain/remote/" + string(s.variant)
}

func (s *runtimeDrainFailover) Setup(t *testing.T) []framework.Option {
	s.inFlight.Store(0)
	s.overlapped.Store(false)
	s.turnEntered = make(chan struct{})
	s.turnEnteredOnce = sync.Once{}
	s.haltingObserved = make(chan struct{})
	s.haltingObservedOnce = sync.Once{}
	s.releaseTurn = make(chan struct{})

	reg := frameworkhost.ActorReg{
		Type: drainGuardActorType,
		Factory: func(_ string, svc *actor.Service) actor.Actor {
			return &drainGuardActor{svc: svc, scenario: s}
		},
		Opts: []actorcore.RegisterActorOption{actorcore.WithIdleTimeout(time.Minute)},
	}

	s.cluster = cluster.New(t, cluster.Options{
		Kind:                    cluster.Remote,
		Variant:                 s.variant,
		Hosts:                   2,
		RuntimeReplicas:         2,
		HostHealthCheckDeadline: 4 * time.Second,
		ProviderQueryTimeout:    time.Second,
		HostRequestTimeout:      2 * time.Second,
		Actors:                  []frameworkhost.ActorReg{reg},
	})
	return []framework.Option{
		framework.WithProcesses(s.cluster.Processes()...),
	}
}

func (s *runtimeDrainFailover) Run(t *testing.T) {
	ctx := t.Context()
	actorID := "drain-mid-rollover-" + string(s.variant)

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			close(s.releaseTurn)
		})
	}
	defer release()

	// Stop both hosts while both runtimes are still up so Host 1 unregisters cleanly from the database before we stop Runtime 1 and pin Host 0 onto Runtime 0
	s.cluster.Host(1).Stop(t)
	s.cluster.Host(0).Stop(t)
	s.cluster.Runtime(1).Stop(t)
	s.cluster.Host(0).Run(t)
	shared.SetHostLabel(s.cluster.Service(0), "h0")

	var owner string
	require.Eventually(t, func() bool {
		env, iErr := s.cluster.Service(0).Invoke(ctx, drainGuardActorType, actorID, "place", nil)
		if iErr != nil {
			return false
		}
		dErr := env.Decode(&owner)
		return dErr == nil
	}, 10*time.Second, 50*time.Millisecond, "initial placement on Host 0 should succeed")
	require.Equal(t, "h0", owner)

	s.cluster.Runtime(1).Run(t)
	s.cluster.Host(1).Run(t)
	shared.SetHostLabel(s.cluster.Service(1), "h1")

	// Hold an active turn on Host 0 while starting Host 0's graceful drain so Runtime 0 receives KindStartDrain
	holdErrCh := make(chan error, 1)
	go func() {
		_, holdErr := s.cluster.Service(0).Invoke(ctx, drainGuardActorType, actorID, "hold", nil)
		holdErrCh <- holdErr
	}()
	select {
	case <-s.turnEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight turn on Host 0 did not start")
	}

	hostStopDone := make(chan struct{})
	go func() {
		s.cluster.Host(0).Stop(t)
		close(hostStopDone)
	}()
	select {
	case <-s.haltingObserved:
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight turn on Host 0 did not observe drain halting signal")
	}

	// Shut down Runtime 0 while Host 0 is mid-drain; handleHostDisconnect must not unregister Host 0 or delete its active_actors row
	s.cluster.Runtime(0).Stop(t)

	// Before Host 0's health check deadline elapses, Host 1 (via Runtime 1) must not be able to activate a second copy of the actor concurrently
	probeCtx, probeCancel := context.WithTimeout(ctx, 800*time.Millisecond)
	_, err := s.cluster.Service(1).Invoke(probeCtx, drainGuardActorType, actorID, "ping", nil)
	probeCancel()
	require.Error(t, err, "surviving runtime must not re-place the actor onto Host 1 while Host 0 is still mid-drain within its health deadline")
	assert.False(t, s.overlapped.Load(), "actor turns must never overlap across Host 0 and Host 1")

	// Let Host 0 finish its turn and complete shutdown
	release()
	<-holdErrCh //nolint:errcheck
	select {
	case <-hostStopDone:
		// Fallthrough
	case <-time.After(15 * time.Second):
		t.Fatal("Host 0 did not finish shutting down")
	}

	// Once Host 0's registration expires past HostHealthCheckDeadline, Runtime 1 places the actor onto Host 1 cleanly without any turn overlap
	var newOwner string
	require.Eventually(t, func() bool {
		pingEnv, pingErr := s.cluster.Service(1).Invoke(ctx, drainGuardActorType, actorID, "ping", nil)
		if pingErr != nil {
			return false
		}
		decErr := pingEnv.Decode(&newOwner)
		return decErr == nil
	}, 20*time.Second, 200*time.Millisecond, "Host 1 should take over the actor once Host 0's health check deadline expires")
	assert.Equal(t, "h1", newOwner)
	assert.False(t, s.overlapped.Load(), "actor turns must never overlap across hosts")
}
