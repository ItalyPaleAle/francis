package runtime

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/italypaleale/go-kit/eventqueue"
	"github.com/italypaleale/go-kit/servicerunner"
	"github.com/italypaleale/go-kit/ttlcache"
	"github.com/italypaleale/go-kit/utils"
	"github.com/quic-go/webtransport-go"
	"k8s.io/utils/clock"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/management"
	"github.com/italypaleale/francis/internal/peer"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/tls/certholder"
	"github.com/italypaleale/francis/internal/wt"
	"github.com/italypaleale/francis/protocol"
)

// Runtime is a standalone Francis runtime
// It coordinates database access on behalf of the application hosts connected to it: host registration, placement lookup, state, alarms, health checks, and alarm dispatch
type Runtime struct {
	provider components.ActorProvider
	hosts    *HostManager

	bind            string
	serverTLSConfig *tls.Config

	// roots holds the cluster roots of both algorithms derived from the runtime PSKs, index 0 of each being the primary used to mint new certificates
	roots *cryptopolicy.Roots
	// floor tracks the cluster feature floor, which decides the features the runtime uses, such as the credentials it presents and trusts
	floor *featurelevel.Floor
	// forceLegacyCrypto keeps the runtime on Ed25519 credentials at feature level 1, which holds the cluster floor at 1 while it's live
	forceLegacyCrypto bool
	// floorFatal receives an error when the runtime can no longer follow the floor, which stops it
	floorFatal chan error
	// featureFloorPollInterval is how often the runtime recomputes the cluster feature floor
	featureFloorPollInterval time.Duration
	// membershipNow asks the membership loop to renew right away, so a new feature level is reported without waiting for the next renewal
	membershipNow chan struct{}
	// certHolder holds the runtime's own certificate and the trust anchors the current floor allows
	certHolder *certholder.Holder
	// serverCertMu serializes minting the runtime's certificate between the periodic renewal and a floor raise
	serverCertMu sync.Mutex
	// serverCertNotAfter is the expiry of the runtime's certificate in Unix milliseconds
	serverCertNotAfter atomic.Int64
	// runtimeID identifies this runtime in its server certificate
	runtimeID string
	// workloadCertTTL is the lifetime of issued host workload certificates
	workloadCertTTL time.Duration
	// bootstrapMethod is the cluster-wide host bootstrap method, either "psk" or "jwt"
	bootstrapMethod string
	// bootstrapPSK validates host PSK challenge-responses, set when bootstrapMethod is "psk"
	bootstrapPSK *bootstrapauth.PSK
	// bootstrapJWTConfig configures the JWT validator, built in Run so its JWKS refresh goroutine is tied to the run context
	bootstrapJWTConfig *bootstrapauth.JWTConfig
	// bootstrapJWT validates host bootstrap tokens, set when bootstrapMethod is "jwt"
	bootstrapJWT *bootstrapauth.JWTValidator

	hostHealthCheckDeadline time.Duration
	alarmsPollInterval      time.Duration
	providerRequestTimeout  time.Duration
	alarmExecutionTimeout   time.Duration
	shutdownGracePeriod     time.Duration
	registrationTimeout     time.Duration

	// unauthLimiter bounds concurrent pre-authentication registration handshakes per IP and globally while allowing mTLS-authenticated reconnects through unimpeded
	unauthLimiter *unauthHandshakeLimiter

	// placementCache holds short-lived actor placement lookups to reduce provider load
	// A nil cache disables runtime-side caching
	placementCache *ttlcache.Cache[string, *cachedPlacement]

	// alarmProcessor schedules leased alarms for dispatch at their due time
	alarmProcessor *eventqueue.Processor[string, *ref.AlarmLease]
	// activeAlarms, retryingAlarms, and leasedAlarms track in-flight, retrying, and owned alarm leases by key, guarded by activeAlarmsLock
	activeAlarmsLock sync.RWMutex
	activeAlarms     map[string]struct{}
	retryingAlarms   map[string]struct{}
	leasedAlarms     map[string]*ref.AlarmLease
	// activeAlarmActors counts the in-flight executions per actor, also guarded by activeAlarmsLock, so removing an actor's placement can wait for them to be finalized
	activeAlarmActors map[string]*actorAlarmExecutions
	// alarmsDraining is set during shutdown to stop new executions from starting, also guarded by activeAlarmsLock
	alarmsDraining bool
	// alarmWg counts in-flight alarm executions so shutdown can wait for them to finish
	alarmWg sync.WaitGroup

	// sendToHost dispatches a request to a connected host and returns its response
	// Tests can substitute a fake host transport
	sendToHost func(ctx context.Context, c *hostConn, env *protocol.Envelope) (*protocol.Envelope, error)

	// metrics holds the OpenTelemetry instruments recorded by the runtime
	metrics *runtimeMetrics

	// advertiseAddress is the address other runtime replicas dial to reach this one, defaulting to one derived from bind
	advertiseAddress string
	// peers sends management requests to other runtime replicas
	peers *peer.Client
	// management serves the management API, nil when it is disabled
	management *management.Server

	log   *slog.Logger
	clock clock.WithTicker
}

// NewRuntime returns a new Runtime backed by the given actor provider
func NewRuntime(provider components.ActorProvider, opts ...RuntimeOption) (*Runtime, error) {
	if provider == nil {
		return nil, errors.New("provider is required")
	}

	options := newRuntimeOptions()
	for _, opt := range opts {
		opt(options)
	}

	if options.bind == "" {
		return nil, errors.New("option Bind is required")
	}
	if len(options.runtimePSKs) == 0 {
		return nil, errors.New("option RuntimePSKs is required")
	}

	// Derive the roots of both algorithms from the runtime PSKs so every runtime sharing the PSKs acts as the same issuer without coordination
	roots, err := cryptopolicy.DeriveRoots(options.runtimePSKs)
	if err != nil {
		return nil, fmt.Errorf("failed to derive cluster CA: %w", err)
	}

	// Default the runtime ID to a random value so its server certificate has a stable identity for the process lifetime
	runtimeID := options.runtimeID
	if runtimeID == "" {
		runtimeID = uuid.NewV4().String()
	}

	// Mint an Ed25519 server certificate from the primary CA to start with, since the floor isn't known until the provider is initialized
	// Run replaces it with an ML-DSA-87 certificate before serving when the cluster has already switched
	floor := featurelevel.NewFloor()
	serverCert, serverCertNotAfter, err := mintServerCert(roots, cryptopolicy.PresentedAlgorithm(floor.Get(), options.forceLegacyCrypto), runtimeID, options.clock.Now())
	if err != nil {
		return nil, fmt.Errorf("failed to mint runtime server certificate: %w", err)
	}
	certHolder := certholder.New(serverCert, roots.Pool(floor.Get()))

	// Resolve the cluster-wide host bootstrap method, which must be exactly one of PSK or JWT
	bootstrapMethod, bootstrapPSK, err := resolveBootstrap(options)
	if err != nil {
		return nil, err
	}

	// Give an explicit advertise address the port of the bind address when it has none, rejecting a malformed one up front rather than when another replica dials it
	advertiseAddress := options.advertiseAddress
	if advertiseAddress != "" {
		advertiseAddress, err = advertiseWithBindPort(advertiseAddress, options.bind)
		if err != nil {
			return nil, err
		}
	}

	// Build the metric instruments from the configured meter, which is a no-op meter unless one was provided
	metrics, err := newRuntimeMetrics(options.meter)
	if err != nil {
		return nil, fmt.Errorf("failed to create runtime metrics: %w", err)
	}

	// The runtime requests but does not require a client certificate, so a first-time bootstrap that presents no certificate and an mTLS reconnect that does both reach the registration handler, which is the authority on whether a session is authenticated
	// Session tickets are disabled so no connection resumes past a root rotation or a feature floor raise, and the key exchange groups follow the floor
	serverTLSConfig := &tls.Config{
		MinVersion:             tls.VersionTLS13,
		GetCertificate:         certHolder.GetCertificate,
		ClientAuth:             tls.RequestClientCert,
		SessionTicketsDisabled: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			// The certificate of a host is checked by the registration handler, so only the group is checked here
			return cryptopolicy.CheckConnection(floor.Get(), tls.ConnectionState{CurveID: cs.CurveID, DidResume: cs.DidResume})
		},
	}
	serverTLSConfig.GetConfigForClient = cryptopolicy.ServerConfigForClient(serverTLSConfig, floor)

	rt := &Runtime{
		provider:                 provider,
		hosts:                    NewHostManager(),
		bind:                     options.bind,
		serverTLSConfig:          serverTLSConfig,
		roots:                    roots,
		floor:                    floor,
		forceLegacyCrypto:        options.forceLegacyCrypto,
		floorFatal:               make(chan error, 1),
		featureFloorPollInterval: utils.PositiveOr(options.featureFloorPollInterval, featureFloorPollInterval),
		membershipNow:            make(chan struct{}, 1),
		certHolder:               certHolder,
		runtimeID:                runtimeID,
		workloadCertTTL:          options.workloadCertTTL,
		bootstrapMethod:          bootstrapMethod,
		bootstrapPSK:             bootstrapPSK,
		bootstrapJWTConfig:       options.hostBootstrapJWT,
		hostHealthCheckDeadline:  options.hostHealthCheckDeadline,
		alarmsPollInterval:       options.alarmsPollInterval,
		providerRequestTimeout:   options.providerRequestTimeout,
		alarmExecutionTimeout:    options.alarmExecutionTimeout,
		shutdownGracePeriod:      options.shutdownGracePeriod,
		registrationTimeout:      options.registrationTimeout,
		unauthLimiter:            newUnauthHandshakeLimiter(defaultMaxUnauthHandshakes, defaultMaxUnauthHandshakesPerIP),
		activeAlarms:             make(map[string]struct{}),
		retryingAlarms:           make(map[string]struct{}),
		leasedAlarms:             make(map[string]*ref.AlarmLease),
		activeAlarmActors:        make(map[string]*actorAlarmExecutions),
		metrics:                  metrics,
		advertiseAddress:         advertiseAddress,
		peers:                    newRuntimePeerClient(certHolder, floor, options.logger),
		log:                      options.logger,
		clock:                    options.clock,
	}
	rt.serverCertNotAfter.Store(serverCertNotAfter.UnixMilli())

	// Follow the cluster feature floor as it rises: record the raise, then let each feature react to it
	floor.Subscribe(rt.onFeatureFloorRaised)
	floor.Subscribe(rt.applyCryptoFloor)

	// Create the management API server when it is enabled
	if options.management != nil {
		rt.management, err = management.NewServer(management.ServerOptions{
			Config:  *options.management,
			Backend: &managementBackend{rt: rt},
			Logger:  options.logger.With(slog.String("scope", "management")),
		})
		if err != nil {
			return nil, fmt.Errorf("failed to create management API server: %w", err)
		}
	}

	// By default, alarms are dispatched to hosts over their WebTransport session
	rt.sendToHost = func(ctx context.Context, c *hostConn, env *protocol.Envelope) (*protocol.Envelope, error) {
		return c.sendRequest(ctx, env)
	}
	return rt, nil
}

// Run starts the runtime and blocks until the context is canceled
func (rt *Runtime) Run(parentCtx context.Context) error {
	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	// Initialize the provider
	initCtx, initCancel := context.WithTimeout(ctx, rt.providerRequestTimeout)
	err := rt.provider.Init(initCtx)
	initCancel()
	if err != nil {
		return fmt.Errorf("failed to init provider: %w", err)
	}

	// Join the cluster feature floor before serving: record this runtime's membership, so it counts toward the floor, then read the floor and follow it
	if rt.forceLegacyCrypto {
		rt.log.WarnContext(ctx, "forceLegacyCrypto is set: this runtime keeps the cluster on Ed25519 credentials while it's running; the option is transitional and will be deprecated in a future release")
	}
	err = rt.initFeatureFloor(ctx)
	if err != nil {
		return err
	}

	// Build the JWT validator here so its background JWKS refresh goroutine is bound to the run context
	if rt.bootstrapJWTConfig != nil {
		rt.bootstrapJWT, err = bootstrapauth.NewJWTValidator(ctx, *rt.bootstrapJWTConfig)
		if err != nil {
			return fmt.Errorf("failed to build JWT validator: %w", err)
		}
	}

	// Create the short-lived placement cache
	// The max TTL is bounded by the host health check deadline so a dead host is never served past it
	rt.placementCache = ttlcache.NewCache[string, *cachedPlacement](&ttlcache.CacheOptions{
		MaxTTL: rt.placementCacheTTL(),
	})
	defer rt.placementCache.Stop()

	// Create the alarm processor before accepting host requests so newly-created alarms can be enqueued immediately
	rt.ensureAlarmProcessor()

	rt.log.InfoContext(ctx, "Starting Francis runtime", slog.String("bind", rt.bind))

	// Close the pooled sessions to other replicas on shutdown
	defer rt.peers.Close()

	services := []servicerunner.Service{
		// Run the WebTransport server that accepts host sessions and runtime peers
		rt.runServer,

		// Fetch and dispatch alarms for the hosts connected to this runtime
		rt.runAlarmFetcher,

		// Renew leases for the alarms owned by connected hosts
		rt.runLeaseRenewal,

		// Renew the runtime's own server and peer certificate before it expires
		rt.runServerCertRenewal,

		// Recompute the cluster feature floor periodically and follow it
		rt.runFeatureFloor,

		// Keep this replica's membership registered, which counts toward the cluster feature floor and lets other replicas route management requests to it
		rt.runMembership,

		// Run the actor provider
		rt.provider.Run,
	}

	// Serve the management API when it is enabled
	// A replica without the API registers its membership without an address, so other replicas know they can't reach its hosts through it
	if rt.management != nil {
		services = append(services, rt.management.Run)
	}

	// Run all background services
	// This blocks until the context is canceled or one of the services returns
	return servicerunner.
		NewServiceRunner(services...).
		Run(ctx)
}

// runServerCertRenewal periodically renews the runtime's own certificate and installs it into certHolder
// Each renewal mints a certificate for the algorithm the current floor calls for
func (rt *Runtime) runServerCertRenewal(ctx context.Context) error {
	return certholder.RunRenewal(ctx, rt.clock, rt.log, time.UnixMilli(rt.serverCertNotAfter.Load()), func(context.Context) (time.Time, error) {
		notAfter, err := rt.renewServerCert()
		if err != nil {
			return time.Time{}, err
		}
		rt.serverCertNotAfter.Store(notAfter.UnixMilli())
		return notAfter, nil
	})
}

// runtimeMaxIncomingStreamsPerSession caps the concurrent streams a single authenticated host session may open
// Without a cap a misbehaving host can flood goroutines and exhaust database connections, one per providerRequestTimeout
const runtimeMaxIncomingStreamsPerSession = 2 << 8

// runServer runs the WebTransport server that accepts host sessions
func (rt *Runtime) runServer(ctx context.Context) error {
	mux := http.NewServeMux()
	var handlers sync.WaitGroup

	// Create the WebTransport server with the shared HTTP/3 and QUIC settings, bounding streams per session
	wtServer := wt.NewServer(rt.bind, rt.serverTLSConfig, mux,
		wt.WithMaxIncomingStreams(runtimeMaxIncomingStreamsPerSession),
	)

	// Health endpoint for liveness probes over plain HTTP/3
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// WebTransport endpoint for host sessions
	mux.HandleFunc(protocol.RuntimeConnectPath, func(w http.ResponseWriter, r *http.Request) {
		// Hosts reconnecting with a valid cluster-CA client certificate are already authenticated at TLS time and bypass the unauthenticated handshake limiter
		var (
			attachEvict func(func())
			releaseSlot func()
		)
		if !rt.hasValidHostTLS(r.TLS) && rt.unauthLimiter != nil {
			var admitted bool
			attachEvict, releaseSlot, admitted = rt.unauthLimiter.admit(r.RemoteAddr)
			if !admitted {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}

		session, rErr := wtServer.Upgrade(w, r)
		if rErr != nil {
			if releaseSlot != nil {
				releaseSlot()
			}

			rt.log.WarnContext(r.Context(), "Failed to upgrade WebTransport session", slog.Any("error", rErr))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if attachEvict != nil {
			attachEvict(func() {
				_ = session.CloseWithError(sessionErrorSuperseded, "registration timed out")
			})
		}

		// Track each session so shutdown waits for its stream handlers and provider cleanup
		handlers.Go(func() {
			rt.serveSession(ctx, session, &handlers, releaseSlot)
		})
	})

	// WebTransport endpoint for other runtime replicas, which send management requests for the hosts this replica owns
	// It is served only with the management API enabled, since the replica is otherwise not registered as a member other replicas can find
	if rt.management != nil {
		mux.HandleFunc(protocol.RuntimePeerPath, rt.handleRuntimePeerConnect(ctx, wtServer, &handlers))
	}

	// Bind before serving so shutdown never races WebTransport's internal startup bookkeeping
	udpAddr, err := net.ResolveUDPAddr("udp", rt.bind)
	if err != nil {
		return fmt.Errorf("error resolving WebTransport bind address: %w", err)
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("error listening for WebTransport connections: %w", err)
	}
	defer conn.Close()

	rt.log.InfoContext(ctx, "Runtime WebTransport server started", slog.String("bind", rt.bind))

	// Coordinate startup and shutdown so Close cannot race Serve and active hosts receive a clean connection close
	serveErr, closeErr := wt.ServeWithContext(ctx, wtServer, conn)
	if closeErr != nil {
		rt.log.WarnContext(ctx, "Runtime WebTransport server shutdown error", slog.Any("error", closeErr))
	}

	// Close waits for upgrades to finish, so no new session can be added while this waits for every accepted session and stream to drain
	handlers.Wait()

	// A closed packet connection is the expected result of context-driven shutdown
	switch {
	case ctx.Err() != nil:
		return nil
	case wt.IsServeError(serveErr):
		return fmt.Errorf("error running WebTransport server: %w", serveErr)
	}

	return nil
}

// serveSession serves a single host's WebTransport session
// The first stream must carry the registration handshake, while subsequent streams are dispatched concurrently
// handlers tracks streams together with their parent session, whose own count keeps further registrations safe until the accept loop ends
func (rt *Runtime) serveSession(parentCtx context.Context, session *webtransport.Session, handlers *sync.WaitGroup, releaseRegistration func()) {
	sessCtx := session.Context()

	// Close the session if the runtime shuts down
	go func() {
		select {
		case <-parentCtx.Done():
			_ = session.CloseWithError(sessionErrorShutdown, "runtime shutting down")
		case <-sessCtx.Done():
		}
	}()

	c := &hostConn{
		session: session,
		log:     rt.log,
	}

	// Perform the registration handshake on the first stream and release the pre-auth handshake slot as soon as it finishes
	ok := rt.handleRegistration(sessCtx, c)
	if releaseRegistration != nil {
		releaseRegistration()
	}
	if !ok {
		_ = session.CloseWithError(sessionErrorSuperseded, "registration failed")
		return
	}

	rt.log.InfoContext(sessCtx, "Host connected",
		slog.String("hostId", c.hostID),
		slog.String("sessionId", c.sessionID),
		slog.String("address", c.address),
	)

	// On session teardown, remove the host from the manager and clean up the provider for a host that drained gracefully
	defer rt.handleHostDisconnect(c)

	// Accept and dispatch subsequent streams until the session ends
	for {
		stream, err := session.AcceptStream(sessCtx)
		if err != nil {
			// The session has ended (clean close, error, or runtime shutdown)
			return
		}

		handlers.Go(func() {
			rt.handleStream(sessCtx, c, stream)
		})
	}
}

// handleHostDisconnect removes a disconnected host from the in-memory manager on session teardown
// Provider registration is never deleted here because a session can close mid-drain (for example during a runtime rolling restart or transient network drop) while the host's actors are still running
// A host that finishes draining sends an explicit KindUnregisterHost before closing, and one whose session dropped mid-drain expires via HostHealthCheckDeadline once its health checks stop
func (rt *Runtime) handleHostDisconnect(c *hostConn) {
	// Only act if the session being torn down is still the one tracked for this host
	// A superseded or stale session must not evict the host's newer session
	removed := rt.hosts.Remove(c.hostID, c.sessionID)
	if !removed {
		return
	}

	// Decrement the connected-hosts gauge for the session we just removed
	rt.metrics.hostsConnected.Add(context.Background(), -1)

	rt.log.Info("Host disconnected", slog.String("hostId", c.hostID))
}

// requestReadTimeout bounds how long an inbound request frame may take to arrive on an accepted stream before it is abandoned
const requestReadTimeout = 30 * time.Second

// handleStream reads a single request from a stream, dispatches it, and writes the response
func (rt *Runtime) handleStream(ctx context.Context, c *hostConn, stream *webtransport.Stream) {
	defer wt.CloseStream(stream)

	req, err := protocol.ReadMessageWithTimeout(stream, requestReadTimeout, protocol.MaxMessageSize)
	if err != nil {
		// Nothing we can usefully respond with if we cannot even read the request
		return
	}

	// Base the handler context on the stream's context rather than the session's
	// The stream context is canceled when this stream's write side closes, which covers both a per-request cancellation (the caller abandons the request and resets the stream) and session or connection teardown
	// The caller bounds the operation with its own context timeout, so no deadline travels on the wire

	// Continue the caller's distributed trace from the trace context carried on the request
	dispatchCtx := protocol.ExtractTraceContext(stream.Context(), req)

	resp := rt.dispatch(dispatchCtx, c, req)
	err = protocol.WriteMessage(stream, resp)
	if err != nil {
		rt.log.WarnContext(ctx, "Failed to write response to host",
			slog.String("hostId", c.hostID),
			slog.String("kind", req.Kind),
			slog.Any("error", err),
		)
	}
}
