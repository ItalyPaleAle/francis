package local

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	backoff "github.com/cenkalti/backoff/v7"
	"github.com/italypaleale/go-kit/eventqueue"
	"github.com/italypaleale/go-kit/servicerunner"
	"github.com/italypaleale/go-kit/ttlcache"
	"github.com/italypaleale/go-kit/utils"
	"k8s.io/utils/clock"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/postgres"
	"github.com/italypaleale/francis/components/sqlite"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/host"
	"github.com/italypaleale/francis/internal/actorcore"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/hosttls"
	"github.com/italypaleale/francis/internal/management"
	"github.com/italypaleale/francis/internal/peer"
	"github.com/italypaleale/francis/internal/providerfactory"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
)

// localCertTTL is the lifetime of a self-issued workload certificate in local mode, renewed automatically at its midpoint
const localCertTTL = 24 * time.Hour

// This file contains code adapted from https://github.com/dapr/dapr/tree/v1.14.5/
// Copyright (C) 2024 The Dapr Authors
// License: Apache2

const (
	defaultShutdownGracePeriod      = 30 * time.Second
	defaultProviderRequestTimeout   = 15 * time.Second
	defaultHostHealthCheckDeadline  = 20 * time.Second
	defaultAlarmsPollInterval       = 1500 * time.Millisecond
	defaultAlarmsLeaseDuration      = 20 * time.Second
	defaultAlarmsFetchAheadInterval = 2500 * time.Millisecond
	defaultAlarmsFetchAheadBatch    = 25
)

// registerRetryInterval is the time between two attempts to register while an earlier registration still holds the address
const registerRetryInterval = 2 * time.Second

type (
	// SQLiteProviderOptions re-exports provider options
	SQLiteProviderOptions = sqlite.SQLiteProviderOptions

	// PostgresProviderOptions re-exports provider options
	PostgresProviderOptions = postgres.PostgresProviderOptions

	// StandaloneMemoryProviderOptions re-exports provider options
	StandaloneMemoryProviderOptions = standalone.StandaloneMemoryOptions

	// StandaloneSQLiteProviderOptions re-exports provider options
	StandaloneSQLiteProviderOptions = standalone.StandaloneSQLiteOptions

	// StandalonePostgresProviderOptions re-exports provider options
	StandalonePostgresProviderOptions = standalone.StandalonePostgresOptions
)

// Host is an actor host.
type Host struct {
	// Address the host is reachable at
	address string

	// Host ID for the registered host
	hostIDLock sync.RWMutex
	hostID     string

	running          atomic.Bool
	draining         atomic.Bool
	drainPersisted   atomic.Bool
	registrationLost atomic.Bool
	adminDrain       actorcore.AdminDrain

	actorProvider components.ActorProvider
	service       *actor.Service
	core          *actorcore.Manager
	// resolver adapts this host to the placement resolver the shared messaging logic depends on
	resolver actorcore.PlacementResolver

	// ready is closed once the host has registered and is safe to invoke
	// It also establishes a happens-before edge so a caller that waits on it observes the fully-initialized host
	readyOnce sync.Once
	ready     chan struct{}

	// peerClient invokes actors owned by other hosts over WebTransport
	peerClient *peer.Client
	// peerServer serves invocations of actors owned by this host over WebTransport
	peerServer *peer.Server
	// management serves the management API, nil when it is disabled
	management *management.Server

	// roots holds the ML-DSA-87 and Ed25519 CA bundles derived from the runtime PSKs (index 0 is the primary issuer)
	roots *cryptopolicy.Roots
	// floor tracks the observed cluster feature floor
	floor *featurelevel.Floor
	// forceLegacyCrypto keeps the host on Ed25519 credentials at the baseline feature level 0
	forceLegacyCrypto bool
	// floorFatal receives an error if the cluster floor advances beyond what this host supports
	floorFatal chan error
	// recordedLevel is the feature level last recorded with the provider, set at registration and then only changed by the health check loop
	// Health checks only send the level when it differs, since a changed level is the only time a health check can raise the floor
	recordedLevel components.FeatureLevel
	// holder stores this host's self-issued workload certificate and the trust bundle, read live by the peer TLS configs
	holder *certholder.Holder
	// selfCertMu serializes certificate issuance between periodic renewal and feature floor updates
	selfCertMu       sync.Mutex
	selfCertNotAfter time.Time

	alarmProcessor *eventqueue.Processor[string, *ref.AlarmLease]
	// alarmsDraining is protected by activeAlarmsLock so no alarm execution can increment alarmWg after shutdown starts waiting
	alarmsDraining bool
	// alarmWg counts all in-flight alarm goroutines so shutdown can wait for them to finish
	alarmWg sync.WaitGroup

	// Actor placement cache
	placementCache *ttlcache.Cache[string, *actorcore.Placement]

	// Active, retrying, and owned alarm leases on this host
	activeAlarmsLock sync.Mutex
	activeAlarms     map[string]struct{}
	retryingAlarms   map[string]struct{}
	leasedAlarms     map[string]*ref.AlarmLease

	bind                   string
	alarmsPollInterval     time.Duration
	providerRequestTimeout time.Duration
	shutdownGracePeriod    time.Duration

	logSource *slog.Logger
	log       *slog.Logger
	clock     clock.WithTicker
}

func (o newHostOptions) getProviderConfig() components.ProviderConfig {
	return components.ProviderConfig{
		HostHealthCheckDeadline:   o.HostHealthCheckDeadline,
		AlarmsLeaseDuration:       o.AlarmsLeaseDuration,
		AlarmsFetchAheadInterval:  o.AlarmsFetchAheadInterval,
		AlarmsFetchAheadBatchSize: o.AlarmsFetchAheadBatchSize,
		MaxHosts:                  o.MaxHosts,
	}
}

// NewHost returns a new actor host.
func NewHost(opts ...HostOption) (h *Host, err error) {
	options := &newHostOptions{}
	for _, opt := range opts {
		opt(options)
	}

	return newHost(options)
}

func newHost(options *newHostOptions) (h *Host, err error) {
	// Validate the address
	if options.Address == "" {
		return nil, errors.New("option Address is required")
	}
	addrHost, addrPort, err := peer.ValidateAddress(options.Address)
	if err != nil {
		return nil, fmt.Errorf("option Address is invalid: %w", err)
	}

	// Set a default logger, which sends logs to /dev/null, if none is passed
	if options.Logger == nil {
		options.Logger = slog.New(slog.DiscardHandler)
	}

	// Set other default values
	if options.BindAddress == "" {
		options.BindAddress = addrHost
	}
	options.BindPort = utils.PositiveOr(options.BindPort, addrPort)
	options.ShutdownGracePeriod = utils.PositiveOr(options.ShutdownGracePeriod, defaultShutdownGracePeriod)
	options.ProviderRequestTimeout = utils.PositiveOr(options.ProviderRequestTimeout, defaultProviderRequestTimeout)
	if options.HostHealthCheckDeadline < time.Second {
		options.HostHealthCheckDeadline = defaultHostHealthCheckDeadline
	}
	if options.AlarmsPollInterval <= 100*time.Millisecond {
		options.AlarmsPollInterval = defaultAlarmsPollInterval
	}
	if options.AlarmsLeaseDuration < time.Second {
		options.AlarmsLeaseDuration = defaultAlarmsLeaseDuration
	}
	if options.AlarmsFetchAheadInterval < 100*time.Millisecond {
		options.AlarmsFetchAheadInterval = defaultAlarmsFetchAheadInterval
	}
	options.AlarmsFetchAheadBatchSize = utils.PositiveOr(options.AlarmsFetchAheadBatchSize, defaultAlarmsFetchAheadBatch)

	// Init a real clock if none is passed
	if options.clock == nil {
		options.clock = &clock.RealClock{}
	}

	// Get the provider
	actorProvider, err := providerfactory.New(options.Logger, options.ProviderOptions, options.getProviderConfig())
	if err != nil {
		return nil, err
	}

	// The provider is owned by the host from here on, so it must be released if the host cannot be created
	defer func() {
		if err != nil {
			_ = actorProvider.Close()
		}
	}()

	// Derive the cluster CA from the runtime PSKs so hosts that share the PSKs authenticate each other with mTLS
	if len(options.RuntimePSKs) == 0 {
		return nil, errors.New("option RuntimePSKs is required")
	}
	roots, err := cryptopolicy.DeriveRoots(options.RuntimePSKs)
	if err != nil {
		return nil, fmt.Errorf("failed to derive cluster CA: %w", err)
	}

	// The holder starts with the trust bundle, and this host's certificate is self-issued once its ID is known at registration
	floor := featurelevel.NewFloor()
	holder := certholder.New(nil, roots.Pool(floor.Get()))

	// Create the host
	h = &Host{
		address:                options.Address,
		actorProvider:          actorProvider,
		roots:                  roots,
		floor:                  floor,
		forceLegacyCrypto:      options.ForceLegacyCrypto,
		floorFatal:             make(chan error, 1),
		holder:                 holder,
		activeAlarms:           map[string]struct{}{},
		retryingAlarms:         map[string]struct{}{},
		leasedAlarms:           map[string]*ref.AlarmLease{},
		alarmsPollInterval:     options.AlarmsPollInterval,
		shutdownGracePeriod:    options.ShutdownGracePeriod,
		providerRequestTimeout: options.ProviderRequestTimeout,
		bind:                   net.JoinHostPort(options.BindAddress, strconv.Itoa(options.BindPort)),
		logSource:              options.Logger,
		clock:                  options.clock,
		ready:                  make(chan struct{}),
	}

	h.service = actor.NewService(h)

	// The actor core owns activation, turn-based invocation, idle deactivation, and halting
	// On deactivation it removes the actor from the provider
	h.core = actorcore.NewManager(actorcore.Options{
		Service:                h.service,
		RemoveActor:            h.removeActor,
		Logger:                 options.Logger,
		Clock:                  options.clock,
		ProviderRequestTimeout: options.ProviderRequestTimeout,
		ShutdownGracePeriod:    options.ShutdownGracePeriod,
	})

	// The resolver lets the shared messaging logic resolve placement through the provider and confirm ownership before activating an actor
	h.resolver = placementResolver{h: h}

	// The peer client invokes actors owned by other hosts over WebTransport, presenting this host's workload certificate for mutual authentication
	h.peerClient = peer.NewClient(peer.ClientConfig{
		TLSConfig: hosttls.PeerClientTLSConfig(holder, floor),
		TLSPolicy: func(cfg *tls.Config) *tls.Config {
			return hosttls.ApplyClientPolicy(cfg, floor)
		},
		DialTimeout: options.ProviderRequestTimeout,
		Log:         options.Logger,
	})

	// The peer server serves invocations of actors owned by this host over WebTransport
	// It reports our host ID so it can reject invocations aimed at a stale placement, and requires a host certificate from every caller
	// Draining is wired so callers receive a retry-later response rather than a hard reset during graceful shutdown
	h.peerServer = peer.NewServer(peer.ServerConfig{
		Bind:                      h.bind,
		TLSConfig:                 hosttls.PeerServerTLSConfig(holder, floor),
		Handler:                   h.peerInvokeObject,
		StreamHandler:             h.peerInvokeStream,
		Log:                       options.Logger,
		HostID:                    h.HostID,
		Draining:                  func() bool { return h.draining.Load() },
		ManagementHandler:         h.handleManagement,
		ManagementResponseWritten: h.managementResponseWritten,
		MaxInFlightRequests:       options.MaxInFlightRequests,
		MaxRequestBodySize:        options.MaxRequestBodySize,
	})

	// Follow the cluster feature floor as it rises: log the raise, then let each feature react to it
	floor.Subscribe(h.onFeatureFloorRaised)
	floor.Subscribe(h.applyCryptoFloor)

	// Create the management API server when it is enabled
	if options.Management != nil {
		h.management, err = h.newManagementServer(*options.Management, options.Logger.With(slog.String("scope", "management")))
		if err != nil {
			return nil, fmt.Errorf("failed to create management API server: %w", err)
		}
	}

	return h, nil
}

// Service returns a Service object configured to interact with this host.
func (h *Host) Service() *actor.Service {
	return h.service
}

// Run the host service
// Note this function is blocking, and will return only when the service is shut down via context cancellation, when a service fails, or after an administrative drain
func (h *Host) Run(parentCtx context.Context) error {
	if !h.running.CompareAndSwap(false, true) {
		return errors.New("service is already running")
	}
	defer h.running.Store(false)

	// A drained host is gone for good
	if !h.adminDrain.Start() {
		return host.ErrAdministrativeDrain
	}
	defer h.adminDrain.Stopped()

	// An administrative drain stops Run by canceling its context, which leads into the graceful teardown
	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()
	h.adminDrain.SetStop(cancel)

	// A new registration starts out not draining
	h.draining.Store(false)
	h.drainPersisted.Store(false)

	// Start the actor core (idle processor) and the placement cache
	h.core.Start()
	defer h.core.Close()

	h.placementCache = ttlcache.NewCache[string, *actorcore.Placement](&ttlcache.CacheOptions{
		MaxTTL: placementCacheMaxTTL,
	})
	defer h.placementCache.Stop()

	// Tear down pooled outbound peer sessions once the host stops serving
	defer h.peerClient.Close()

	// Release the provider's resources, including the database connection it established, once the host stops
	// The host built the provider in NewHost, so it owns it
	defer func() {
		closeErr := h.actorProvider.Close()
		if closeErr != nil {
			h.logSource.Warn("Error closing actor provider", slog.Any("error", closeErr))
		}
	}()

	// Perform provider initialization steps
	initCtx, initCancel := context.WithTimeout(parentCtx, h.providerRequestTimeout)
	err := h.actorProvider.Init(initCtx)
	initCancel()
	if err != nil {
		return fmt.Errorf("failed to init provider: %w", err)
	}

	// Read the current cluster feature floor before registering so the host reports the appropriate feature level
	if h.forceLegacyCrypto {
		h.logSource.WarnContext(ctx, "forceLegacyCrypto is enabled: holding the cluster on Ed25519 credentials while this host is running - this option will be deprecated in a future release")
	}
	floorCtx, floorCancel := context.WithTimeout(parentCtx, h.providerRequestTimeout)
	floor, err := h.actorProvider.RaiseFeatureFloor(floorCtx)
	floorCancel()
	if err != nil {
		return fmt.Errorf("failed to read the cluster feature floor: %w", err)
	}
	err = h.followFeatureFloor(floor)
	if err != nil {
		return fmt.Errorf("failed to join the cluster: %w", err)
	}

	// Register the host
	h.recordedLevel = h.featureLevel()
	res, err := h.register(ctx)
	if errors.Is(err, components.ErrFeatureLevelBelowFloor) && h.forceLegacyCrypto {
		return fmt.Errorf("failed to register actor host: %w: %w", errForceLegacyCrypto, err)
	} else if err != nil {
		return fmt.Errorf("failed to register actor host: %w", err)
	}

	h.registrationLost.Store(false)
	h.setHostID(res.HostID)
	h.log = h.logSource.With(slog.String("hostId", res.HostID))
	h.core.SetLogger(h.log)

	// Self-issue this host's workload certificate now that its ID is known, so the peer server can present it and peers can verify it
	certNotAfter, err := h.issueSelfCert()
	if err != nil {
		return fmt.Errorf("failed to issue workload certificate: %w", err)
	}
	h.selfCertNotAfter = certNotAfter

	// Follow the floor the registration reported, which may have just been raised
	err = h.followFeatureFloor(res.FeatureFloor)
	if err != nil {
		return fmt.Errorf("failed to join the cluster: %w", err)
	}

	h.log.InfoContext(ctx, "Registered actor host", slog.String("address", h.address))

	// Create the alarm processor before exposing readiness so newly-created alarms can be enqueued immediately
	h.activeAlarmsLock.Lock()
	h.alarmsDraining = false
	h.alarmProcessor = eventqueue.NewProcessor(eventqueue.Options[string, *ref.AlarmLease]{
		ExecuteFn: h.executeAlarm,
	})
	h.activeAlarmsLock.Unlock()

	// Signal readiness now that the host is registered and its fields are initialized
	// Closing the channel also publishes those writes to any goroutine that waits on Ready
	h.readyOnce.Do(func() { close(h.ready) })

	// Bootstrap the singleton actors now that the host can serve invocations
	if len(h.core.SingletonActorTypes()) > 0 {
		go h.core.BootstrapSingletons(ctx)
	}

	// The peer server runs under its own context, so it keeps serving while local actors drain and the host unregisters
	// Throughout that window it rejects new invocations with a retry-later error, and it can still write the reply to an administrative drain
	// Registered before the unregister and halt defers, so it runs after both (LIFO)
	stopPeer, watchPeer := runDetached(parentCtx, "peer server", h.peerServer.Run)
	defer func() {
		// Hosts that invoked this one may keep its placements cached for up to placementCacheMaxTTL
		// Until those entries expire, keep answering their invocations with a host mismatch, which makes them re-resolve right away instead of timing out on an address that no longer answers
		// The cap keeps a wall clock that jumped backwards from stretching the wait
		time.Sleep(min(time.Until(h.peerServer.LastInvocation().Add(placementCacheMaxTTL)), placementCacheMaxTTL))
		stopPeer()
	}()

	// Upon returning, we unregister the host so it can be removed cleanly
	// If the application crashes and this code isn't executed, eventually the host will be removed for not sending health checks periodically
	// Registered before the health check and halt defers, so it runs after both (LIFO): actors must be halted before the host registration is removed
	defer func() {
		defer h.setHostID("")
		if h.registrationLost.Load() {
			return
		}

		// Use a background context here as the parent one is likely canceled at this point
		unregisterCtx, unregisterCancel := context.WithTimeout(context.Background(), h.providerRequestTimeout)
		defer unregisterCancel()

		unregisterErr := h.actorProvider.UnregisterHost(unregisterCtx, res.HostID, components.UnregisterHostOpts{})
		if unregisterErr != nil {
			h.log.WarnContext(unregisterCtx, "Error unregistering actor host", slog.Any("error", unregisterErr))
			return
		}

		h.log.InfoContext(ctx, "Unregistered actor host")
	}()

	// Health checks run under their own context too, and stop only once the actors have halted
	// Halting can take longer than the health check deadline, and a registration that expired meanwhile would let other hosts activate actors that are still halting here
	// The shutdown service finishes actor halting before the runner returns and these defers stop health checks and unregister
	stopHealthChecks, watchHealthChecks := runDetached(parentCtx, "health checks", h.runHealthChecks)
	defer stopHealthChecks()

	services := []servicerunner.Service{
		// Start actor halting as soon as the runner cancels, before waiting for jobs that need cancellation or the halt signal
		func(shutdownCtx context.Context) error {
			<-shutdownCtx.Done()
			_, timeout := h.adminDrain.BeginStopping()
			h.draining.Store(true)
			h.stopAlarmProcessor()
			if h.registrationLost.Load() {
				// Registration expired in the provider, so cancel in-flight calls and drop actors read-only without touching placements
				h.core.BarActivations()
				abandonErr := h.core.AbandonAll()
				if abandonErr != nil {
					h.log.Warn("Error abandoning actors after registration loss", slog.Any("error", abandonErr))
				}
			} else {
				h.persistDraining()
				h.core.DrainAll(timeout)
			}
			h.alarmWg.Wait()
			return nil
		},

		// Stop the host if health checks, which run on their own context, fail
		watchHealthChecks,

		// Stop the host if it can no longer follow the cluster feature floor
		h.watchFloorFatal,

		// Run the alarm fetcher in background
		h.runAlarmFetcher,

		// In background also renew leases and the host's self-issued workload certificate
		h.runLeaseRenewal,
		h.runCertRenewal,

		// Stop the host if the peer server, which runs on its own context, exits early
		watchPeer,

		// Run the actor provider
		h.actorProvider.Run,
	}

	// Serve the management API when it is enabled
	if h.management != nil {
		services = append(services, h.management.Run)
	}

	// Run all services
	// This blocks until the context is canceled or one of the services returns
	err = servicerunner.
		NewServiceRunner(services...).
		Run(ctx)

	// Report an administrative drain, which is the reason the services stopped
	if h.adminDrain.Accepted() {
		return errors.Join(host.ErrAdministrativeDrain, err)
	}
	return err
}

// register registers the host, and waits for an earlier registration at the same address to expire
// A host that restarts after a crash finds the registration it left behind, which can't be told apart from a live host's until it misses the health check deadline
func (h *Host) register(ctx context.Context) (components.RegisterHostRes, error) {
	// Whoever still holds the address after the deadline keeps sending health checks, so it's a live host
	maxWait := h.actorProvider.HealthCheckPolicy().Deadline() + registerRetryInterval

	return backoff.Retry(ctx, func() (components.RegisterHostRes, error) {
		registerCtx, cancel := context.WithTimeout(ctx, h.providerRequestTimeout)
		defer cancel()
		res, err := h.actorProvider.RegisterHost(registerCtx, components.RegisterHostReq{
			Address:      h.address,
			ActorTypes:   h.core.RegisteredActorTypes(),
			FeatureLevel: h.recordedLevel,
		})
		if err != nil && !errors.Is(err, components.ErrHostAlreadyRegistered) {
			return res, backoff.Permanent(err)
		}
		return res, err
	},
		backoff.WithBackOff(backoff.NewConstantBackOff(registerRetryInterval)),
		backoff.WithMaxElapsedTime(maxWait),
		backoff.WithNotify(func(err error, _ time.Duration) {
			h.logSource.WarnContext(ctx, "Address is still registered, waiting for the registration to expire", slog.String("address", h.address), slog.Any("error", err))
		}),
	)
}

// issueSelfCert generates a fresh key pair and signs this host's workload certificate from the primary CA of the algorithm the current floor calls for, installing it in the holder
func (h *Host) issueSelfCert() (time.Time, error) {
	h.selfCertMu.Lock()
	defer h.selfCertMu.Unlock()

	hostID := h.HostID()
	if hostID == "" || h.registrationLost.Load() {
		return time.Time{}, nil
	}

	alg := cryptopolicy.PresentedAlgorithm(h.floor.Get(), h.forceLegacyCrypto)
	priv, err := ca.GenerateKey(alg)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to generate workload key: %w", err)
	}

	der, err := h.roots.Primary(alg).IssueWorkloadCert(ca.HostURI(hostID), priv.Public(), localCertTTL)
	if err != nil {
		return time.Time{}, err
	}

	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to parse issued certificate: %w", err)
	}

	h.holder.SetCertificate(&tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
		Leaf:        leaf,
	})

	return h.clock.Now().Add(localCertTTL), nil
}

// runCertRenewal periodically renews this host's self-issued workload certificate while the registration remains active
func (h *Host) runCertRenewal(ctx context.Context) error {
	return certholder.RunRenewal(ctx, h.clock, h.log, h.selfCertNotAfter, func(context.Context) (time.Time, error) {
		return h.issueSelfCert()
	})
}

// persistDraining marks the host draining in the provider, once per registration, so no new actor is placed on it
// A failure is logged and otherwise ignored, since the host is shutting down either way and its registration is removed shortly after
func (h *Host) persistDraining() {
	if !h.drainPersisted.CompareAndSwap(false, true) {
		return
	}

	hostID := h.HostID()
	if hostID == "" {
		return
	}

	// Use a background context, as the host's own context is likely canceled at this point
	ctx, cancel := context.WithTimeout(context.Background(), h.providerRequestTimeout)
	defer cancel()
	_, err := h.actorProvider.UpdateActorHost(ctx, hostID, components.UpdateActorHostReq{Draining: true})
	switch {
	case errors.Is(err, components.ErrHostUnregistered):
		// The registration is already gone, so there is nothing to mark
		h.log.Debug("Host registration is gone - not marking it draining")
	case err != nil:
		h.log.Warn("Error marking the host draining", slog.Any("error", err))
	}
}

// runDetached runs fn under a context that is not canceled with the host's, so it can keep going during the graceful teardown
// It returns a function that stops fn and waits for it to return, and a service that stops the host if fn returns before the host stops
func runDetached(parentCtx context.Context, name string, fn func(ctx context.Context) error) (stop func(), watch servicerunner.Service) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parentCtx))
	done := make(chan struct{})
	var err error
	go func() {
		err = fn(ctx)
		close(done)
	}()

	stop = func() {
		cancel()
		<-done
	}
	watch = func(ctx context.Context) error {
		select {
		case <-done:
			if err != nil {
				return fmt.Errorf("%s stopped: %w", name, err)
			}
			return fmt.Errorf("%s stopped unexpectedly", name)
		case <-ctx.Done():
			return nil
		}
	}
	return stop, watch
}

// HaltAll halts all user actors active on the host, gracefully
func (h *Host) HaltAll() error {
	return h.core.HaltAllUserActors()
}

// Ready returns a channel that is closed once the host has registered and is safe to invoke.
func (h *Host) Ready() <-chan struct{} {
	return h.ready
}

// HostID returns the ID of the host.
func (h *Host) HostID() string {
	h.hostIDLock.RLock()
	defer h.hostIDLock.RUnlock()
	return h.hostID
}

func (h *Host) setHostID(hostID string) {
	h.hostIDLock.Lock()
	h.hostID = hostID
	h.hostIDLock.Unlock()
}

// removeActor removes an actor placement from the provider only if it is still placed on this host
func (h *Host) removeActor(ctx context.Context, r ref.ActorRef) error {
	h.invalidatePlacement(r)

	hostID := h.HostID()
	if hostID == "" {
		return components.ErrNoActor
	}

	return h.actorProvider.RemoveActor(ctx, r, components.RemoveActorOpts{
		HostID: hostID,
	})
}

// Halt gracefully halts an actor that is hosted on the current host
func (h *Host) Halt(actorType string, actorID string) error {
	err := ref.ValidateComponents(actorType, actorID)
	if err != nil {
		return err
	}

	return h.core.Halt(actorType, actorID)
}

// HaltDeferred gracefully halts an actor that is hosted on the current host
// This is a non-blocking variant of the Halt method, which runs in background
func (h *Host) HaltDeferred(actorType string, actorID string) {
	h.core.HaltDeferred(actorType, actorID)
}

func (h *Host) runHealthChecks(parentCtx context.Context) error {
	var err error

	// Create one stateful policy that the retry loop resets before every sequence
	policy := h.actorProvider.HealthCheckPolicy()
	h.log.DebugContext(parentCtx, "Starting background health checks", slog.Any("interval", policy.Interval()))
	defer h.log.Debug("Stopped background health checks")

	// Start the periodic schedule early enough to leave the policy's full retry budget before expiry
	t := h.clock.NewTicker(policy.Interval())
	defer t.Stop()

	// Let the policy own the delays so its attempt counter stays in sync with them
	retryOpts := []backoff.RetryOption{
		backoff.WithBackOff(policy),
		backoff.WithNotify(func(err error, _ time.Duration) {
			h.log.WarnContext(parentCtx, "Health check error, will retry", slog.Any("error", err))
		}),
	}

	// Run one attempt sequence on each scheduled health check, which keeps retrying until the budget is spent
	for {
		select {
		case <-t.C():
			// Send the level only when it changed, since that's the only time a health check can raise the floor
			// Once the host follows the latest level it supports, the floor can't rise past its own level while it's registered, so there's no need to read it
			req := components.UpdateActorHostReq{
				UpdateLastHealthCheck: true,
				ReturnFeatureFloor:    h.floor.Get() < featurelevels.Latest(),
			}
			level := h.featureLevel()
			if level != h.recordedLevel {
				req.FeatureLevel = level
			}

			h.log.DebugContext(parentCtx, "Sending health check to the provider")
			var res components.UpdateActorHostRes
			budgetCtx, budgetCancel := context.WithTimeout(parentCtx, policy.Budget())
			res, err = backoff.Retry(budgetCtx, func() (components.UpdateActorHostRes, error) {
				ctx, cancel := context.WithTimeout(budgetCtx, policy.AttemptTimeout())
				defer cancel()
				req.Retry = policy.Attempts() > 0
				r, rErr := h.actorProvider.UpdateActorHost(ctx, h.HostID(), req)
				switch {
				case errors.Is(rErr, components.ErrHostUnregistered):
					// Registration has expired, so no point in retrying anymore
					return r, backoff.Permanent(rErr)
				case rErr != nil:
					return r, rErr
				default:
					return r, nil
				}
			}, retryOpts...)
			budgetCancel()
			if err != nil {
				h.registrationLost.Store(true)
				h.setHostID("")
				h.log.ErrorContext(parentCtx, "Health check failed", slog.Any("error", err))
				return fmt.Errorf("failed to perform health check: %w", err)
			}
			if req.FeatureLevel > 0 {
				h.recordedLevel = req.FeatureLevel
			}

			// Follow the floor the health check returned, or stop the host if it exceeds what this host supports
			if req.ReturnFeatureFloor {
				h.observeHealthCheckFloor(res.FeatureFloor)
			}
		case <-parentCtx.Done():
			// Stop when the context is canceled
			return parentCtx.Err()
		}
	}
}
