package remote

import (
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/mldsa"
	cryptorand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/italypaleale/go-kit/utils"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/utils/clock"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/host"
	"github.com/italypaleale/francis/internal/actorcore"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/channelbind"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/legacycrypto"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
	"github.com/italypaleale/francis/internal/tracing"
	"github.com/italypaleale/francis/internal/wt"
	"github.com/italypaleale/francis/protocol"
)

// errNotConnected is returned by host-to-runtime requests when there is no active runtime session
var errNotConnected = errors.New("not connected to a runtime")

// errFatalRegistration wraps a registration rejection that will never succeed on retry, such as every replica rejecting the protocol version
var errFatalRegistration = errors.New("runtime permanently rejected registration")

// runtimeHandlers are the callbacks invoked for runtime-initiated requests
type runtimeHandlers struct {
	// executeAlarm runs an alarm for an actor owned by this host and returns the result
	executeAlarm func(ctx context.Context, req protocol.ExecuteAlarmRequest) (protocol.ExecuteAlarmResponse, *protocol.Error)
	// terminateActor halts an actor active on this host, reporting whether the actor was not active
	terminateActor func(ctx context.Context, req protocol.TerminateActorRequest) (protocol.TerminateActorResponse, *protocol.Error)
	// jobFailed runs an actor's optional JobFailed hook after the runtime has dead-lettered a job
	jobFailed func(ctx context.Context, req protocol.JobFailedRequest) *protocol.Error
	// snapshot returns a page of the actors active on this host for the management API
	snapshot func(ctx context.Context, req protocol.HostSnapshotRequest) (protocol.HostSnapshotResponse, *protocol.Error)
}

// runtimeClientConfig configures a runtimeClient
type runtimeClientConfig struct {
	addresses   []string
	peerAddress string
	actorTypes  []protocol.ActorHostType
	tlsConfig   *tls.Config
	// holder stores the live workload certificate and trust bundle, updated on bootstrap and renewal
	holder *certholder.Holder
	// trust keeps the trust anchors in per-algorithm partitions and publishes them to holder
	trust *trustStore
	// floor tracks the cluster feature floor the runtimes report, which decides the features the host uses
	floor *featurelevel.Floor
	// forceLegacyCrypto keeps the host on Ed25519 credentials at feature level 1
	forceLegacyCrypto bool
	// bootstrapPSK proves the host with a channel-bound challenge-response, set for PSK bootstrap
	bootstrapPSK *bootstrapauth.PSK
	// bootstrapTokenFn returns a fresh bootstrap JWT, set for JWT bootstrap
	bootstrapTokenFn func() (string, error)
	requestTimeout   time.Duration
	minBackoff       time.Duration
	maxBackoff       time.Duration
	handlers         runtimeHandlers

	// onDrainStart is called once at the very start of graceful shutdown, before anything else, so the host can mark itself draining and begin rejecting new peer invocations
	onDrainStart func()

	// onDrain is called once during graceful shutdown, while the runtime session is still alive, to drain local actors after the runtime has been told we are draining
	// The timeout bounds the drain of an administrative drain, and is zero for a shutdown through context cancellation, which waits for every actor to halt
	onDrain func(timeout time.Duration)

	// onSessionEnd is called after a live runtime session ends, before reconnecting, so the host can drop cached placements that may have gone stale while disconnected
	onSessionEnd func()

	// onIdentityReset is called when a registration returns a fresh host identity rather than reattaching to the previous one, so the host can drop every actor it was still holding under the old identity
	onIdentityReset func()

	log   *slog.Logger
	clock clock.WithTicker
}

// runtimeClient maintains a persistent WebTransport session to one runtime replica at a time
// It registers the host, sends periodic health checks, serves runtime-initiated requests, and reconnects to another runtime address when the current session fails, reattaching to the same host registration
type runtimeClient struct {
	cfg       runtimeClientConfig
	transport *webtransport.Transport
	// transportDialed records that the transport has dialed at least once, which is what makes it safe to close
	// The WebTransport dialer initializes its cancel function on its first dial, and its Close calls that function without checking, so closing one that never dialed dereferences a nil
	transportDialed atomic.Bool
	// dialedConn is the QUIC connection the transport dialed last, which dialQUIC records so the session's teardown can close it
	// Only the goroutine running Run dials, so only it reads and writes the field
	dialedConn *quic.Conn

	identityMu sync.Mutex

	mu                  sync.RWMutex
	session             *webtransport.Session
	hostID              string
	sessionID           string
	sessionVersion      uint16
	sessionRuntimeAlg   ca.Algorithm
	sessionGen          uint64
	lastHealthCheck     time.Time
	healthDeadline      time.Duration
	registrationExpired bool
	disconnectStop      chan struct{}

	readyOnce sync.Once
	ready     chan struct{}

	// drain tracks an administrative drain, which is never cleared so the host never reattaches after it was accepted
	// Triggering it stops serving the live session, which starts the graceful teardown
	drain actorcore.AdminDrain

	// converting is set while a conversion renewal runs, so only one runs at a time
	converting atomic.Bool
	// reconnectSame is set when the client closed its session to authenticate with a converted certificate, so it reconnects to the same replica right away
	reconnectSame atomic.Bool
	// unreachableFloorWarned is set once the host warned that it can't reach the floor a runtime reported, so the warning isn't repeated on every health check
	unreachableFloorWarned atomic.Bool

	// inboundRejected counts streams rejected for being above the inbound concurrency limit since the last warning
	inboundRejected atomic.Int64
	// inboundRejectLastWarn is the time of the last warning about rejected streams, in Unix nanoseconds
	inboundRejectLastWarn atomic.Int64
}

// newRuntimeClient returns a runtimeClient with defaults filled in
func newRuntimeClient(cfg runtimeClientConfig) *runtimeClient {
	if cfg.log == nil {
		cfg.log = slog.New(slog.DiscardHandler)
	}
	if cfg.clock == nil {
		cfg.clock = &clock.RealClock{}
	}
	if cfg.floor == nil {
		cfg.floor = featurelevel.NewFloor()
	}
	if cfg.trust == nil {
		// Without a configured trust store the client behaves like the unpinned path, starting from whatever roots the holder already has
		cfg.trust = &trustStore{holder: cfg.holder}
	}
	cfg.requestTimeout = utils.PositiveOr(cfg.requestTimeout, 15*time.Second)
	cfg.minBackoff = utils.PositiveOr(cfg.minBackoff, 500*time.Millisecond)
	cfg.maxBackoff = utils.PositiveOr(cfg.maxBackoff, 10*time.Second)

	rc := &runtimeClient{
		cfg:       cfg,
		transport: wt.NewDialer(cfg.tlsConfig),
		ready:     make(chan struct{}),
	}
	rc.transport.DialAddr = rc.dialQUIC
	return rc
}

// Ready returns a channel that is closed once the client has registered with a runtime for the first time
func (rc *runtimeClient) Ready() <-chan struct{} {
	return rc.ready
}

// HostID returns the current provider-backed host ID, or empty if not yet registered
func (rc *runtimeClient) HostID() string {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	return rc.hostID
}

// Run connects to a runtime and keeps the session alive, reconnecting on failure until the context is canceled
func (rc *runtimeClient) Run(ctx context.Context) error {
	// A drained host is gone for good, so it must not register again
	if !rc.drain.Start() {
		return host.ErrAdministrativeDrain
	}
	defer rc.drain.Stopped()
	defer rc.stopDisconnectWatcher()

	// Only a transport that dialed can be closed, for the reason on transportDialed
	// Run returns below without dialing whenever its context is already canceled, which is what a host that is shut down as soon as it starts does
	defer func() {
		if rc.transportDialed.Load() {
			_ = rc.transport.Close()
		}
	}()

	// Start at a random address so replicas spread the initial connections
	// #nosec G404 -- not security-sensitive
	idx := rand.IntN(len(rc.cfg.addresses))
	attempt := 0

	// lockReported is true while the host keeps finding the cluster locked, after it has said so once
	lockReported := false

	// versionRejections counts consecutive protocol version rejections, so the host gives up only once every replica rejected the version in one pass
	// Replicas can run different releases during an upgrade, so one replica's rejection doesn't mean the others reject it too
	versionRejections := 0

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Move to the next runtime address each attempt so failures roll over to other replicas
		addr := rc.cfg.addresses[idx%len(rc.cfg.addresses)]
		idx++

		// Connect and serve this address until the session ends or the context is canceled
		established, err := rc.connectAndServe(ctx, addr)

		// Once a drain was received the host has started its teardown, so it must not reattach anywhere, even if the session dropped before the teardown finished
		if rc.drain.Accepted() {
			rc.cfg.log.InfoContext(ctx, "Host drained by an administrator; not reconnecting", slog.String("address", addr))
			return host.ErrAdministrativeDrain
		}
		if ctx.Err() != nil {
			// The context was canceled: this is a graceful shutdown
			return nil
		}
		if errors.Is(err, errFatalRegistration) {
			// The runtime rejected our registration in a way that no reconnect can fix, so stop and report it rather than spinning and never closing Ready
			rc.cfg.log.ErrorContext(ctx, "Runtime permanently rejected registration; giving up", slog.String("address", addr), slog.Any("error", err))
			return err
		}

		// Give up on a protocol version only once every configured replica rejected it in a row
		if isProtocolErrorCode(err, protocol.ErrCodeProtocolVersion) {
			versionRejections++
			if versionRejections >= len(rc.cfg.addresses) {
				err = fmt.Errorf("%w: every runtime replica rejected the protocol version: %w", errFatalRegistration, err)
				rc.cfg.log.ErrorContext(ctx, "Runtime permanently rejected registration; giving up", slog.String("address", addr), slog.Any("error", err))
				return err
			}
		} else {
			versionRejections = 0
		}

		// A locked cluster rejects every registration until an administrator releases the lock, which is expected rather than a failure
		// The host says so once, rather than on every attempt, and again only if the lock comes back after something else happened
		locked := isProtocolErrorCode(err, protocol.ErrCodeClusterLocked)
		switch {
		case locked && !lockReported:
			rc.cfg.log.InfoContext(ctx, "Cluster is locked for exclusive access; will keep trying to register until it's released", slog.String("address", addr))
		case locked:
			rc.cfg.log.DebugContext(ctx, "Cluster is still locked for exclusive access", slog.String("address", addr))
		case err != nil:
			rc.cfg.log.WarnContext(ctx, "Runtime connection failed, will reconnect", slog.String("address", addr), slog.Any("error", err))
		default:
			rc.cfg.log.InfoContext(ctx, "Runtime session ended, will reconnect", slog.String("address", addr))
		}
		lockReported = locked

		// Invoke the onSessionEnd callback before reconnecting
		if established && rc.cfg.onSessionEnd != nil {
			rc.cfg.onSessionEnd()
		}

		// A session closed to authenticate with a converted certificate reconnects to the same replica without waiting, which is known to be reachable and on the new side of the switch
		if rc.reconnectSame.Swap(false) && err == nil {
			idx--
			attempt = 0
			continue
		}

		// Reset the backoff after a session that actually connected, so a long-lived session reconnects quickly
		if established {
			attempt = 0
		}
		attempt++

		// Wait out the backoff before retrying, unless we are shutting down
		delay := rc.backoffDelay(attempt)
		t := rc.cfg.clock.NewTimer(delay)
		select {
		case <-t.C():
		case <-ctx.Done():
			t.Stop()
			return nil
		}
	}
}

// connectAndServe dials a runtime, registers, then serves the session until it ends or the context is canceled
// The bool return is true if a session was successfully established before it ended
func (rc *runtimeClient) connectAndServe(ctx context.Context, addr string) (bool, error) {
	// Open the QUIC/WebTransport connection to this runtime address
	dialCtx, cancel := context.WithTimeout(ctx, rc.cfg.requestTimeout)
	session, conn, err := rc.dial(dialCtx, addr)
	cancel()
	if err != nil {
		return false, fmt.Errorf("failed to dial runtime: %w", err)
	}

	defer func() {
		// Always tear the session down when we stop serving it
		_ = session.CloseWithError(0, "")

		// The transport closes the session's QUIC connection from a goroutine of its own, which a process that exits as soon as Run returns may never get to run
		// The runtime would then only see the host leave once the connection idles out, so the connection is closed here, which returns once the CONNECTION_CLOSE is sent
		_ = conn.CloseWithError(quic.ApplicationErrorCode(http3.ErrCodeNoError), "")
	}()

	// Perform the registration handshake, which (re)claims our host identity with the runtime
	regCtx, cancel := context.WithTimeout(ctx, rc.cfg.requestTimeout)
	resp, version, err := rc.register(regCtx, session)
	cancel()
	if err != nil {
		return false, rc.registrationFailed(session, err)
	}

	// Normalize the health check deadline advertised by the runtime
	healthDeadline := time.Duration(resp.HealthCheckDeadlineMs) * time.Millisecond
	if healthDeadline <= time.Second {
		healthDeadline = components.DefaultHostHealthCheckDeadline
	}

	// A registration that did not reattach means the runtime issued us a fresh identity, so whatever we still hold from our previous one is no longer ours
	// This happens when our old registration expired while we were away, in which case the cluster has already been free to place those actors on other hosts
	// Serialize against disconnect-expiry teardown so actors are dropped before the session is published
	rc.identityMu.Lock()
	rc.stopDisconnectWatcher()
	if !resp.Reattached && rc.cfg.onIdentityReset != nil {
		rc.cfg.onIdentityReset()
	}
	rc.setSession(session, resp.HostID, resp.SessionID, healthDeadline, version)
	rc.identityMu.Unlock()
	defer rc.clearSession()

	// Signal first-time readiness so callers waiting on Ready can proceed
	rc.readyOnce.Do(func() { close(rc.ready) })

	rc.cfg.log.InfoContext(ctx, "Connected to runtime",
		slog.String("address", addr),
		slog.String("hostId", resp.HostID),
		slog.Bool("reattached", resp.Reattached),
	)

	// Serve the session under a context we cancel on return, or when an accepted administrative drain stops serving it, which leads into the graceful teardown below
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	rc.drain.SetStop(cancel)
	defer rc.drain.SetStop(nil)

	// Health checks follow the session rather than serveCtx, so they keep going through the teardown below until this function returns
	// Halting can take longer than the health check deadline, and a registration that expired meanwhile would let other hosts activate actors that are still halting here
	healthCtx, stopHealthChecks := context.WithCancel(session.Context())
	defer stopHealthChecks()
	go rc.runHealthChecks(healthCtx, session, healthDeadline)

	// Renew the workload certificate before it expires, while the session is alive
	go rc.runCertRenewal(serveCtx, rc.certNotAfter(resp.CertNotAfterMs))

	// Follow the floor the runtime reported, converting to ML-DSA-87 right away if the cluster already switched
	go rc.followFeatureFloor(serveCtx, session, resp.FeatureFloor)

	// Serve runtime-initiated requests until the session ends or the context is canceled
	waitInbound := rc.serveInbound(serveCtx, session, sessionIdentity{hostID: resp.HostID, sessionID: resp.SessionID})

	// A canceled context or an accepted administrative drain means we are shutting down gracefully
	// If the session dropped after a drain was received, the teardown still runs: whatever the dead session cannot deliver is left to the runtime's health expiry
	// Order matters: mark ourselves draining, tell the runtime, then drain local actors, all while the session is still alive
	drain, drainTimeout := rc.beginTeardown(ctx.Err() != nil)
	if drain {
		// Mark the host draining so the peer server rejects new invocations with retry-later before any actors are halted
		if rc.cfg.onDrainStart != nil {
			rc.cfg.onDrainStart()
		}

		// Tell the runtime we are starting to drain so it excludes us from new placements and alarm leases while keeping existing placements intact
		rc.sendStartDrain(session, resp.HostID, resp.SessionID, drainTimeout)

		// If the session drops mid-drain and the health check deadline elapses before draining finishes, abandon remaining actors so they cannot overlap with placements moved elsewhere
		stopDrainWatch := rc.watchMidDrainExpiry(session, healthDeadline)

		// Drain local actors so their deactivation can persist state and clear placement through the still-open runtime session
		if rc.cfg.onDrain != nil {
			rc.cfg.onDrain(drainTimeout)
		}
		stopDrainWatch()

		// Let admitted jobs write their responses before the session closes, after actor draining releases their executions
		waitInbound()

		// Unregister the host in the provider only after all local actors and inbound turns have finished
		if session.Context().Err() == nil {
			rc.sendUnregister(session, resp.HostID, resp.SessionID)
		}
	}
	return true, nil
}

// dial establishes a WebTransport session with the runtime at addr, and returns it with the QUIC connection it runs on
func (rc *runtimeClient) dial(ctx context.Context, addr string) (*webtransport.Session, *quic.Conn, error) {
	url := "https://" + addr + protocol.RuntimeConnectPath

	// Recorded before the call rather than after, since the dial initializes the transport before it can fail
	rc.transportDialed.Store(true)
	rc.dialedConn = nil
	rsp, session, err := rc.transport.Dial(ctx, url, nil)
	if err != nil {
		return nil, nil, err
	}

	if rsp.StatusCode < 200 || rsp.StatusCode >= 300 {
		_ = session.CloseWithError(0, "")
		return nil, nil, fmt.Errorf("runtime returned unexpected status %d", rsp.StatusCode)
	}

	return session, rc.dialedConn, nil
}

// dialQUIC dials the QUIC connection of a new session for the transport, the same way the transport does by default, and records it in dialedConn
// The offered key exchange groups follow the cluster feature floor at the time of the dial
func (rc *runtimeClient) dialQUIC(ctx context.Context, addr string, tlsConfig *tls.Config, quicConfig *quic.Config) (*quic.Conn, error) {
	if rc.cfg.floor != nil {
		tlsConfig = cryptopolicy.ApplyClient(tlsConfig, rc.cfg.floor.Get())
	}
	conn, err := quic.DialAddrEarly(ctx, addr, tlsConfig, quicConfig)
	if err != nil {
		return nil, err
	}

	rc.dialedConn = conn
	return conn, nil
}

// reconnectCertMargin is how much valid lifetime the workload certificate must have left to be used for an mTLS reconnect
// It covers clock skew between the host and runtime plus the time the registration round-trip takes, so a certificate the runtime would reject as expired is never used to reconnect
const reconnectCertMargin = 5 * time.Minute

// register performs the registration handshake on the first stream of a new session, returning the response and the session's protocol version
// A host with no usable workload certificate bootstraps, while one that still holds a valid certificate reconnects over mTLS
func (rc *runtimeClient) register(ctx context.Context, session *webtransport.Session) (protocol.RegisterHostResponse, uint16, error) {
	// Registration is the first exchange on a new session, so it gets its own dedicated stream
	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		return protocol.RegisterHostResponse{}, 0, fmt.Errorf("failed to open registration stream: %w", err)
	}
	defer wt.CloseStream(stream)

	runtimeAlg := sessionRuntimeAlgorithm(session)

	// A host still holding an Ed25519 certificate after the cluster retired Ed25519 can't reconnect with it, so it enrolls again with ML-DSA-87
	if rc.canReconnect() && rc.certAlgorithm() == ca.AlgorithmEd25519 && rc.cfg.trust.legacyRetired() && !rc.cfg.forceLegacyCrypto {
		rc.cfg.log.WarnContext(ctx, "The cluster retired Ed25519 before this host converted its certificate; enrolling again with ML-DSA-87, which assigns a new host ID")
		rc.cfg.holder.SetCertificate(nil)
	}

	if rc.canReconnect() {
		// The certificate decides the version: an Ed25519 certificate runs protocol v1, and an ML-DSA-87 one protocol v2
		version := protocol.ProtocolVersionV1
		if rc.certAlgorithm() == ca.AlgorithmMLDSA87 {
			version = protocol.ProtocolVersionV2
		}
		resp, err := rc.reconnect(ctx, stream, version, runtimeAlg)
		return resp, version, err
	}

	// A bootstrapping host learns which side of the switch the cluster is on from the runtime's certificate
	version := protocol.ProtocolVersionV1
	if runtimeAlg == ca.AlgorithmMLDSA87 && !rc.cfg.forceLegacyCrypto {
		version = protocol.ProtocolVersionV2
	}
	resp, err := rc.bootstrap(ctx, session, stream, version, runtimeAlg)
	return resp, version, err
}

// registrationFailed turns a registration error into the error connectAndServe returns, deciding whether the host can still succeed
func (rc *runtimeClient) registrationFailed(session *webtransport.Session, err error) error {
	// A host below the cluster feature floor recovers on its own only when it can raise its level, which it can do by enrolling again with ML-DSA-87 if it still presents Ed25519
	// Otherwise the rejection is final, since every replica reads the same floor and the floor never decreases
	if isProtocolErrorCode(err, protocol.ErrCodeFeatureLevel) {
		if rc.canEnrollMLDSA87() && rc.certAlgorithm() != ca.AlgorithmMLDSA87 {
			rc.cfg.holder.SetCertificate(nil)
			return fmt.Errorf("failed to register with runtime: %w", err)
		}
		return fmt.Errorf("%w: this host's feature level is below the cluster feature floor, and it can't reach the floor: %s: %w", errFatalRegistration, rc.belowFloorHint(), err)
	}

	// A runtime presenting ML-DSA-87 that refuses protocol v1 has retired Ed25519, so a host holding an Ed25519 certificate enrolls again with ML-DSA-87
	if isProtocolErrorCode(err, protocol.ErrCodeProtocolVersion) &&
		rc.certAlgorithm() == ca.AlgorithmEd25519 &&
		sessionRuntimeAlgorithm(session) == ca.AlgorithmMLDSA87 &&
		rc.canEnrollMLDSA87() {
		rc.cfg.holder.SetCertificate(nil)
	}

	return fmt.Errorf("failed to register with runtime: %w", err)
}

// canReconnect reports whether the holder has a workload certificate with enough lifetime left to reconnect over mTLS
// An expired or soon-to-expire certificate would be rejected by the runtime, so the host bootstraps again instead of looping on a doomed mTLS reconnect
func (rc *runtimeClient) canReconnect() bool {
	cert := rc.cfg.holder.Certificate()
	if cert == nil || cert.Leaf == nil {
		return false
	}
	return rc.cfg.clock.Now().Add(reconnectCertMargin).Before(cert.Leaf.NotAfter)
}

// certAlgorithm returns the algorithm of the workload certificate the host holds, or an empty value without one
func (rc *runtimeClient) certAlgorithm() ca.Algorithm {
	cert := rc.cfg.holder.Certificate()
	if cert == nil || cert.Leaf == nil {
		return ""
	}
	alg, err := ca.CertAlgorithm(cert.Leaf)
	if err != nil {
		return ""
	}
	return alg
}

// featureLevel returns the host's feature level: the latest level it supports, lowered to the limit of each feature
func (rc *runtimeClient) featureLevel() components.FeatureLevel {
	return featurelevel.Report(rc.cryptoLevelLimit(rc.certAlgorithm()))
}

// cryptoLevelLimit returns the highest feature level a host presenting the given algorithm can report
// A host that pins no ML-DSA-87 root couldn't verify the runtimes once the cluster switches, so it's held at level 1
func (rc *runtimeClient) cryptoLevelLimit(presented ca.Algorithm) components.FeatureLevel {
	if presented != ca.AlgorithmMLDSA87 && !rc.cfg.trust.trustsMLDSA87() {
		return components.FeatureLevelBaseline
	}
	return cryptopolicy.LevelLimit(presented, rc.cfg.forceLegacyCrypto)
}

// canEnrollMLDSA87 reports whether the host may enroll with ML-DSA-87 credentials, which needs an ML-DSA-87 root to verify the runtime with and forceLegacyCrypto unset
func (rc *runtimeClient) canEnrollMLDSA87() bool {
	return !rc.cfg.forceLegacyCrypto && rc.cfg.trust.trustsMLDSA87()
}

// belowFloorHint returns what an operator must do for a host the cluster rejected below its feature floor
// A host held back by its credentials needs a pin or a setting changed, which an upgrade alone doesn't do
func (rc *runtimeClient) belowFloorHint() string {
	if !rc.canEnrollMLDSA87() {
		return "upgrade Francis, pin the ML-DSA-87 root (see the print-ca subcommand), and unset forceLegacyCrypto"
	}
	return "upgrade Francis"
}

// sessionRuntimeAlgorithm returns the algorithm of the certificate the runtime presented on a session
func sessionRuntimeAlgorithm(session *webtransport.Session) ca.Algorithm {
	alg, _ := cryptopolicy.PeerAlgorithm(session.SessionState().ConnectionState.TLS)
	return alg
}

// newWorkloadKey generates a workload key for a protocol version and encodes its public half the way that version sends it
func newWorkloadKey(version uint16) (crypto.Signer, []byte, error) {
	if version >= protocol.ProtocolVersionV2 {
		priv, err := mldsa.GenerateKey(mldsa.MLDSA87())
		if err != nil {
			return nil, nil, fmt.Errorf("failed to generate workload key: %w", err)
		}
		spki, err := ca.MarshalWorkloadKey(priv.PublicKey())
		if err != nil {
			return nil, nil, fmt.Errorf("failed to encode workload key: %w", err)
		}
		return priv, spki, nil
	}

	pub, priv, err := ed25519.GenerateKey(cryptorand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to generate workload key: %w", err)
	}
	return priv, pub, nil
}

// encodeWorkloadKey encodes the public half of an existing workload key the way a protocol version sends it
func encodeWorkloadKey(version uint16, priv crypto.Signer) ([]byte, error) {
	switch k := priv.Public().(type) {
	case ed25519.PublicKey:
		if version >= protocol.ProtocolVersionV2 {
			return nil, errors.New("protocol v2 requires an ML-DSA-87 workload key")
		}
		return k, nil
	case *mldsa.PublicKey:
		if version < protocol.ProtocolVersionV2 {
			return nil, errors.New("protocol v1 requires an Ed25519 workload key")
		}
		return ca.MarshalWorkloadKey(k)
	default:
		return nil, fmt.Errorf("unsupported workload key type %T", priv)
	}
}

// bootstrap authenticates a first-time host with PSK or JWT, then installs the issued workload certificate and trust bundle
func (rc *runtimeClient) bootstrap(ctx context.Context, session *webtransport.Session, stream protocol.Stream, version uint16, runtimeAlg ca.Algorithm) (protocol.RegisterHostResponse, error) {
	// Generate a fresh workload key the runtime will sign into a certificate
	priv, rawPub, err := newWorkloadKey(version)
	if err != nil {
		return protocol.RegisterHostResponse{}, err
	}

	reg := protocol.RegisterHostRequest{
		Address:          rc.cfg.peerAddress,
		ActorTypes:       rc.cfg.actorTypes,
		WorkloadPubKey:   rawPub,
		FeatureLevel:     int(rc.bootstrapLevel(version)),
		PinnedAlgorithms: rc.cfg.trust.pinnedAlgorithms,
	}

	// Attach the bootstrap credential for the configured method
	var pskState *pskHandshakeState
	switch {
	case rc.cfg.bootstrapPSK != nil:
		var authErr error
		pskState, authErr = rc.pskHandshake(ctx, session, stream, version)
		if authErr != nil {
			return protocol.RegisterHostResponse{}, authErr
		}
		reg.Auth = pskState.auth
	case rc.cfg.bootstrapTokenFn != nil:
		token, tokErr := rc.cfg.bootstrapTokenFn()
		if tokErr != nil {
			return protocol.RegisterHostResponse{}, fmt.Errorf("failed to obtain bootstrap token: %w", tokErr)
		}
		cb, cbErr := channelbind.Export(session)
		if cbErr != nil {
			return protocol.RegisterHostResponse{}, fmt.Errorf("failed to compute channel binding: %w", cbErr)
		}
		proof, proofErr := signJWTProof(version, priv, rawPub, cb, token)
		if proofErr != nil {
			return protocol.RegisterHostResponse{}, proofErr
		}
		reg.Auth = protocol.RegisterAuth{
			Method: bootstrapauth.MethodJWT,
			Token:  token,
			Proof:  proof,
		}
	default:
		return protocol.RegisterHostResponse{}, errors.New("no bootstrap method configured")
	}

	out, err := rc.sendRegister(ctx, stream, version, reg)
	if err != nil {
		return protocol.RegisterHostResponse{}, err
	}

	// Verify the runtime's channel-bound proof before trusting an unpinned CA bundle or issued certificate
	if pskState != nil && !rc.cfg.bootstrapPSK.VerifyServerProof(pskState.cb, pskState.clientNonce, pskState.serverNonce, out.ServerProof) {
		return protocol.RegisterHostResponse{}, errors.New("runtime failed PSK authentication")
	}

	// Install the issued certificate and trust bundle so this and later connections use mTLS
	err = rc.installIdentity(priv, out.HostID, version, runtimeAlg, out.WorkloadCertDER, out.CABundlePEM, out.CryptoBundles)
	if err != nil {
		return protocol.RegisterHostResponse{}, err
	}
	return out, nil
}

// bootstrapLevel returns the level a bootstrapping host reports for a protocol version, which decides the algorithm of the certificate it enrolls for
func (rc *runtimeClient) bootstrapLevel(version uint16) components.FeatureLevel {
	return featurelevel.Report(rc.cryptoLevelLimit(bundleAlgorithm(version)))
}

// signJWTProof signs the JWT bootstrap proof in the format of a protocol version
func signJWTProof(version uint16, priv crypto.Signer, rawPub []byte, cb []byte, token string) ([]byte, error) {
	if version >= protocol.ProtocolVersionV2 {
		k, ok := priv.(*mldsa.PrivateKey)
		if !ok {
			return nil, errors.New("protocol v2 requires an ML-DSA-87 workload key")
		}
		return bootstrapauth.SignJWTChannelBinding(k, rawPub, cb, token)
	}

	k, ok := priv.(ed25519.PrivateKey)
	if !ok {
		return nil, errors.New("protocol v1 requires an Ed25519 workload key")
	}
	return legacycrypto.SignJWTChannelBindingV1(k, cb, token), nil
}

// reconnect re-registers a host that already holds a workload certificate, identified by the client certificate the TLS layer presented
func (rc *runtimeClient) reconnect(ctx context.Context, stream protocol.Stream, version uint16, runtimeAlg ca.Algorithm) (protocol.RegisterHostResponse, error) {
	// Reuse the current key so an identity reset needs only a replacement certificate, not an unrelated key rotation
	cert := rc.cfg.holder.Certificate()
	if cert == nil || cert.Leaf == nil {
		return protocol.RegisterHostResponse{}, errors.New("workload certificate is not available for reconnect")
	}
	priv, ok := cert.PrivateKey.(crypto.Signer)
	if !ok {
		return protocol.RegisterHostResponse{}, errors.New("workload certificate has no usable private key")
	}
	rawPub, err := encodeWorkloadKey(version, priv)
	if err != nil {
		return protocol.RegisterHostResponse{}, err
	}

	// PreviousHostID lets the runtime reattach us, and it is cross-checked against our certificate identity
	out, err := rc.sendRegister(ctx, stream, version, protocol.RegisterHostRequest{
		PreviousHostID:   rc.HostID(),
		Address:          rc.cfg.peerAddress,
		ActorTypes:       rc.cfg.actorTypes,
		WorkloadPubKey:   rawPub,
		FeatureLevel:     int(rc.featureLevel()),
		PinnedAlgorithms: rc.cfg.trust.pinnedAlgorithms,
	})
	if err != nil {
		return protocol.RegisterHostResponse{}, err
	}

	// A successful reattach keeps the current certificate and only refreshes the trust bundles
	if out.Reattached {
		err = rc.cfg.trust.apply(runtimeAlg, bundleAlgorithm(version), out.CABundlePEM, out.CryptoBundles)
		if err != nil {
			return protocol.RegisterHostResponse{}, err
		}
		return out, nil
	}

	// Install the replacement certificate for the new host ID before publishing the reconnected session
	err = rc.installIdentity(priv, out.HostID, version, runtimeAlg, out.WorkloadCertDER, out.CABundlePEM, out.CryptoBundles)
	if err != nil {
		return protocol.RegisterHostResponse{}, err
	}
	return out, nil
}

// bundleAlgorithm returns the algorithm of the main trust bundle of a protocol version
func bundleAlgorithm(version uint16) ca.Algorithm {
	if version >= protocol.ProtocolVersionV2 {
		return ca.AlgorithmMLDSA87
	}
	return ca.AlgorithmEd25519
}

// pskHandshakeState holds the transcript inputs needed to verify the runtime's proof once registration succeeds
type pskHandshakeState struct {
	auth        protocol.RegisterAuth
	cb          []byte
	clientNonce []byte
	serverNonce []byte
}

// pskHandshake performs the challenge step of the PSK bootstrap on the registration stream and produces the host proof
// The runtime proves knowledge of the PSK in its registration reply only after verifying the host's proof
// The challenge is the first frame of the stream, so it carries the protocol version the host requests
func (rc *runtimeClient) pskHandshake(ctx context.Context, session *webtransport.Session, stream protocol.Stream, version uint16) (*pskHandshakeState, error) {
	// Bind the proofs to this exact TLS session so a MitM that terminates TLS cannot relay them
	cb, err := channelbind.Export(session)
	if err != nil {
		return nil, fmt.Errorf("failed to compute channel binding: %w", err)
	}

	clientNonce, err := bootstrapauth.Nonce()
	if err != nil {
		return nil, err
	}

	begin, err := protocol.NewRequest(protocol.KindRegisterHostAuth, protocol.RegisterAuthBeginRequest{
		Method:      bootstrapauth.MethodPSK,
		ClientNonce: clientNonce,
	})
	if err != nil {
		return nil, err
	}
	begin.ProtocolVersion = version

	// First exchange on the stream: send the nonce and read the runtime's nonce challenge
	challengeEnv, err := protocol.RoundTrip(ctx, stream, begin)
	if err != nil {
		return nil, err
	}
	perr, isErr := challengeEnv.AsError()
	if isErr {
		return nil, perr
	}
	var challenge protocol.RegisterAuthChallengeResponse
	err = challengeEnv.DecodePayload(&challenge)
	if err != nil {
		return nil, fmt.Errorf("failed to decode challenge: %w", err)
	}
	if len(challenge.ServerNonce) != bootstrapauth.NonceSize {
		return nil, errors.New("invalid PSK challenge from runtime")
	}

	clientProof := rc.cfg.bootstrapPSK.ClientProof(cb, clientNonce, challenge.ServerNonce)
	return &pskHandshakeState{
		auth:        protocol.RegisterAuth{Method: bootstrapauth.MethodPSK, Proof: clientProof},
		cb:          cb,
		clientNonce: clientNonce,
		serverNonce: challenge.ServerNonce,
	}, nil
}

// sendRegister writes a registration request at the given protocol version and decodes the runtime's response
// The runtime echoes the version it accepted, which the host validates before publishing the session
func (rc *runtimeClient) sendRegister(ctx context.Context, stream protocol.Stream, version uint16, reg protocol.RegisterHostRequest) (protocol.RegisterHostResponse, error) {
	req, err := protocol.NewRequest(protocol.KindRegisterHost, reg)
	if err != nil {
		return protocol.RegisterHostResponse{}, err
	}
	req.ProtocolVersion = version

	resp, err := protocol.RoundTrip(ctx, stream, req)
	if err != nil {
		return protocol.RegisterHostResponse{}, err
	}

	// A structured error here means the runtime rejected the registration, for example a protocol version mismatch or failed authentication
	perr, isErr := resp.AsError()
	if isErr {
		return protocol.RegisterHostResponse{}, perr
	}

	var out protocol.RegisterHostResponse
	err = resp.DecodePayload(&out)
	if err != nil {
		return protocol.RegisterHostResponse{}, fmt.Errorf("failed to decode registration response: %w", err)
	}
	if out.ProtocolVersion != version {
		return protocol.RegisterHostResponse{}, fmt.Errorf("runtime accepted protocol version %d instead of the requested %d", out.ProtocolVersion, version)
	}
	return out, nil
}

// installIdentity validates a freshly issued workload certificate, applies the trust bundles, and stores the certificate in the holder, so the next handshake presents and verifies against them
// The bundles are applied first, so the certificate is checked against the roots the host trusts from now on, and the current identity stays in place when anything fails
func (rc *runtimeClient) installIdentity(priv crypto.Signer, hostID string, version uint16, runtimeAlg ca.Algorithm, certDER []byte, bundlePEM [][]byte, extra protocol.CryptoBundles) error {
	if len(certDER) == 0 {
		return errors.New("runtime did not issue a workload certificate")
	}
	if len(bundlePEM) == 0 {
		return errors.New("runtime did not return a trust bundle")
	}

	// Parse the leaf so the TLS stack does not have to re-parse it on every handshake
	leaf, err := x509.ParseCertificate(certDER)
	if err != nil {
		return fmt.Errorf("failed to parse issued certificate: %w", err)
	}

	err = rc.cfg.trust.apply(runtimeAlg, bundleAlgorithm(version), bundlePEM, extra)
	if err != nil {
		return err
	}

	pub, ok := priv.Public().(interface{ Equal(x crypto.PublicKey) bool })
	if !ok {
		return errors.New("unsupported workload key")
	}
	err = rc.cfg.trust.verifyLeaf(leaf, hostID, pub)
	if err != nil {
		return err
	}

	rc.cfg.holder.SetCertificate(&tls.Certificate{
		Certificate: [][]byte{certDER},
		PrivateKey:  priv,
		Leaf:        leaf,
	})
	return nil
}

// certRenewRetryDelay is how soon a failed certificate renewal is retried
const certRenewRetryDelay = 5 * time.Second

// certNotAfter resolves the certificate expiry used to schedule renewal, preferring the value the runtime reported and falling back to the installed certificate
func (rc *runtimeClient) certNotAfter(reportedMs int64) time.Time {
	if reportedMs > 0 {
		return time.UnixMilli(reportedMs)
	}
	cert := rc.cfg.holder.Certificate()
	if cert != nil && cert.Leaf != nil {
		return cert.Leaf.NotAfter
	}
	return time.Time{}
}

// runCertRenewal renews the workload certificate before it expires, until the session context ends
func (rc *runtimeClient) runCertRenewal(ctx context.Context, notAfter time.Time) {
	// Without a known expiry there is nothing to schedule, which only happens if no certificate was ever installed
	if notAfter.IsZero() {
		return
	}

	for {
		// Renew at the midpoint of the remaining lifetime so there is ample time to retry before expiry
		wait := notAfter.Sub(rc.cfg.clock.Now()) / 2
		if wait < 0 {
			wait = 0
		}

		t := rc.cfg.clock.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}

		newNotAfter, err := rc.renewCert(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			rc.cfg.log.WarnContext(ctx, "Workload certificate renewal failed; will retry", slog.Any("error", err))
			retry := rc.cfg.clock.NewTimer(certRenewRetryDelay)
			select {
			case <-ctx.Done():
				retry.Stop()
				return
			case <-retry.C():
			}
			continue
		}
		notAfter = newNotAfter
	}
}

// renewCert generates a fresh key of the session's algorithm, asks the runtime to sign it over the authenticated session, and installs the result
func (rc *runtimeClient) renewCert(ctx context.Context) (time.Time, error) {
	_, _, _, version, _ := rc.sessionSnapshot()
	return rc.renewCertAt(ctx, version)
}

// renewCertAt renews the workload certificate with a key for the given protocol version
// A version above the session's is a conversion renewal, which exchanges an Ed25519 credential for an ML-DSA-87 one over a v1 session once the cluster floor reaches 2
func (rc *runtimeClient) renewCertAt(ctx context.Context, version uint16) (time.Time, error) {
	priv, rawPub, err := newWorkloadKey(version)
	if err != nil {
		return time.Time{}, err
	}

	reqCtx, cancel := context.WithTimeout(ctx, rc.cfg.requestTimeout)
	defer cancel()

	var out protocol.RenewCertResponse
	err = rc.doRequestVersion(reqCtx, version, protocol.KindRenewCert, protocol.RenewCertRequest{WorkloadPubKey: rawPub}, &out)
	if err != nil {
		return time.Time{}, err
	}

	_, hostID, _, _, runtimeAlg := rc.sessionSnapshot()
	err = rc.installIdentity(priv, hostID, version, runtimeAlg, out.WorkloadCertDER, out.CABundlePEM, out.CryptoBundles)
	if err != nil {
		return time.Time{}, err
	}
	rc.observeFloor(out.FeatureFloor)

	rc.cfg.log.InfoContext(ctx, "Renewed workload certificate")
	return time.UnixMilli(out.CertNotAfterMs), nil
}

// observeFloor follows a floor a runtime reported
// A host that can't reach the floor doesn't follow it, and the runtimes reject it once it reconnects, since a raised floor admits no member below it
func (rc *runtimeClient) observeFloor(reported int) {
	floor := components.FeatureLevel(reported)
	err := featurelevel.CheckReachable(floor, cryptopolicy.ReachableLevel(rc.cfg.forceLegacyCrypto))
	if err != nil {
		if !rc.unreachableFloorWarned.Swap(true) {
			rc.cfg.log.Warn("This host can't follow the cluster feature floor; "+rc.belowFloorHint(), slog.Any("error", err))
		}
		return
	}
	rc.cfg.floor.Observe(floor)

	// Apply the floor to each feature on every report, since some steps depend on the session the report arrived on
	rc.applyCryptoFloor(floor)
}

// applyCryptoFloor applies the levels of the switch to ML-DSA-87 that don't need a new certificate
// Once a session authenticated with ML-DSA-87 reports floor 3, the host stops trusting Ed25519 in memory, while maybeConvert handles floor 2
func (rc *runtimeClient) applyCryptoFloor(floor components.FeatureLevel) {
	if floor < components.FeatureLevelPQ {
		return
	}
	_, _, _, _, runtimeAlg := rc.sessionSnapshot()
	if rc.cfg.trust.retireLegacy(runtimeAlg) {
		rc.cfg.log.Info("The cluster retired Ed25519 credentials; this host no longer trusts them. Remove the Ed25519 root from the pinned CA, since a restart reads it again")
	}
}

// followFeatureFloor records the floor a runtime reported at registration, and converts the host's credentials if the cluster already switched
func (rc *runtimeClient) followFeatureFloor(ctx context.Context, session *webtransport.Session, floor int) {
	rc.observeFloor(floor)
	rc.maybeConvert(ctx, session)
}

// maybeConvert converts the host's Ed25519 credential to ML-DSA-87 once the cluster floor reaches 2
// It renews over the current v1 session with an ML-DSA-87 key, which keeps the host ID and needs no new bootstrap credential, then closes the session so the host reconnects with the new certificate
func (rc *runtimeClient) maybeConvert(ctx context.Context, session *webtransport.Session) {
	if rc.cfg.forceLegacyCrypto || rc.cfg.floor.Get() < components.FeatureLevelTrustPQ {
		return
	}
	if rc.certAlgorithm() != ca.AlgorithmEd25519 || !rc.cfg.trust.trustsMLDSA87() {
		return
	}
	if !rc.converting.CompareAndSwap(false, true) {
		return
	}
	defer rc.converting.Store(false)

	_, err := rc.renewCertAt(ctx, protocol.ProtocolVersionV2)
	if err != nil {
		if ctx.Err() == nil {
			rc.cfg.log.WarnContext(ctx, "Failed to convert the workload certificate to ML-DSA-87; will retry after the next health check", slog.Any("error", err))
		}
		return
	}

	rc.cfg.log.InfoContext(ctx, "Converted the workload certificate to ML-DSA-87; reconnecting to authenticate with it")
	rc.reconnectSame.Store(true)
	_ = session.CloseWithError(0, "converting to ML-DSA-87")
}

// runHealthChecks sends periodic health checks and closes the session after the retry policy is exhausted
func (rc *runtimeClient) runHealthChecks(ctx context.Context, session *webtransport.Session, deadline time.Duration) {
	// A missing deadline can only come from an incompatible runtime, so retain a safe fallback while reconnecting
	if deadline <= time.Second {
		deadline = components.DefaultHostHealthCheckDeadline
	}

	// Derive the same schedule the runtime's provider uses from the advertised deadline
	policy := components.NewHealthCheckPolicy(deadline)
	t := rc.cfg.clock.NewTicker(policy.Interval())
	defer t.Stop()

	// Run one bounded attempt sequence on each scheduled health check
	for {
		select {
		case <-t.C():
			// Retry transient health check failures within the time reserved before the runtime's deadline
			retryOpts := []backoff.RetryOption{
				backoff.WithBackOff(policy),
				backoff.WithNotify(func(err error, _ time.Duration) {
					rc.cfg.log.WarnContext(ctx, "Health check error, will retry", slog.Any("error", err))
				}),
			}
			_, err := backoff.Retry(ctx, func() (struct{}, error) {
				reqCtx, cancel := context.WithTimeout(ctx, policy.AttemptTimeout())
				defer cancel()

				var resp protocol.HealthCheckResponse
				rErr := rc.doRequest(reqCtx, protocol.KindHealthCheck, protocol.HealthCheckRequest{
					Retry:        policy.Attempts() > 0,
					FeatureLevel: int(rc.featureLevel()),
				}, &resp)
				if rErr == nil {
					rc.observeFloor(resp.FeatureFloor)
				}
				if isProtocolErrorCode(rErr, protocol.ErrCodeHostUnregistered) || isProtocolErrorCode(rErr, protocol.ErrCodeSessionSuperseded) {
					return struct{}{}, backoff.Permanent(rErr)
				}
				return struct{}{}, rErr
			}, retryOpts...)

			if err == nil {
				rc.noteHealthCheck()
				continue
			}

			// Exhausting the policy means this session cannot be trusted to remain registered
			if ctx.Err() == nil {
				if isProtocolErrorCode(err, protocol.ErrCodeHostUnregistered) {
					rc.markRegistrationExpired()
				}

				rc.cfg.log.WarnContext(ctx, "Health check failed; closing session to reconnect", slog.Any("error", err))
				_ = session.CloseWithError(0, "health check failed")
				return
			}
		case <-ctx.Done():
			// The session ended or we are shutting down
			return
		}
	}
}

const (
	// inboundConcurrencyLimit caps the goroutines handling runtime-initiated requests in a single session
	// The runtime only sends alarm dispatch and actor-termination requests, so a small bound is sufficient (a higher value would indicate a misbehaving or compromised runtime)
	inboundConcurrencyLimit = 128

	// inboundRejectLimit caps the goroutines replying retry-later to streams that arrive while a session is at its inbound concurrency limit
	// Beyond this limit, streams are closed without a reply, so a flooding runtime cannot make the host spawn goroutines without limit
	inboundRejectLimit = 32

	// inboundRejectTimeout bounds the whole exchange (reading the request and writing the retry-later reply) on a stream rejected for being above the concurrency limit
	inboundRejectTimeout = 5 * time.Second

	// inboundRejectWarnInterval is the minimum interval between warnings about streams rejected for being above the concurrency limit
	inboundRejectWarnInterval = 10 * time.Second
)

// sessionIdentity is the host and session ID the runtime assigned to one session at registration
type sessionIdentity struct {
	hostID    string
	sessionID string
}

// serveInbound accepts and dispatches runtime-initiated streams until the session ends
// The identity is the one assigned to this session, so requests are checked against the session they arrived on rather than a newer one
func (rc *runtimeClient) serveInbound(ctx context.Context, session *webtransport.Session, identity sessionIdentity) func() {
	var handlers sync.WaitGroup
	// Per-session semaphores that bound how many inbound streams are handled concurrently, and how many rejections are in flight
	sem := make(chan struct{}, inboundConcurrencyLimit)
	rejectSem := make(chan struct{}, inboundRejectLimit)
	for {
		stream, err := session.AcceptStream(ctx)
		if err != nil {
			// The session has ended or the context was canceled
			return handlers.Wait
		}

		// Reject new streams when already at the concurrency limit rather than letting goroutines pile up without bound
		select {
		case sem <- struct{}{}:
		default:
			rc.rejectOverLimit(ctx, stream, rejectSem)
			continue
		}

		handlers.Go(func() {
			defer func() {
				// Release the semaphore
				<-sem
			}()

			// Run the handler on the stream's context so it outlives admission during actor draining, while still canceling if the runtime abandons the request or the session closes
			rc.handleInbound(stream.Context(), ctx, stream, identity)
		})
	}
}

// rejectOverLimit rejects a stream that arrived while the session is at its inbound concurrency limit, without blocking the accept loop
// The reply runs on its own goroutine bounded by rejectSem, and a stream that finds that bound full too is closed without a reply
func (rc *runtimeClient) rejectOverLimit(ctx context.Context, stream *webtransport.Stream, rejectSem chan struct{}) {
	// Make saturation visible to operators without logging once per rejected stream
	rc.warnInboundRejected(ctx)

	// Claim a rejection slot, or drop the stream when even the rejections are saturated
	select {
	case rejectSem <- struct{}{}:
	default:
		wt.CloseStream(stream)
		return
	}

	go func() {
		defer func() {
			// Release the rejection slot
			<-rejectSem
		}()
		defer wt.CloseStream(stream)

		// Reply with retry-later so the runtime sees a structured, retryable error rather than a failed round trip
		replyRetryLater(stream)
	}()
}

// replyRetryLater reads one request from a stream and replies with a retry-later error, bounding the whole exchange with a deadline
func replyRetryLater(stream protocol.Stream) {
	// A single deadline covers both the read and the write, so a stalled runtime cannot pin the goroutine
	err := stream.SetDeadline(time.Now().Add(inboundRejectTimeout))
	if err != nil {
		return
	}

	// Read the request first, since the runtime writes it before waiting for the reply
	req, err := protocol.ReadMessage(stream)
	if err != nil {
		// We cannot respond if we could not even read the request
		return
	}

	// Tell the runtime to retry once the host has spare capacity
	perr := protocol.NewError(protocol.ErrCodeRetryLater, "host has too many in-flight runtime requests").WithRetryAfter(time.Second)
	_ = protocol.WriteMessage(stream, req.ErrorReply(perr))
}

// warnInboundRejected counts a stream rejected for being above the inbound concurrency limit, and logs a warning at most once per inboundRejectWarnInterval
func (rc *runtimeClient) warnInboundRejected(ctx context.Context) {
	// Count the rejection so the next warning reports every stream rejected since the previous one
	rc.inboundRejected.Add(1)

	// Only the caller that advances the last-warning time logs, so concurrent sessions do not log the same interval twice
	now := rc.cfg.clock.Now().UnixNano()
	last := rc.inboundRejectLastWarn.Load()
	if last != 0 && now-last < int64(inboundRejectWarnInterval) {
		return
	}
	if !rc.inboundRejectLastWarn.CompareAndSwap(last, now) {
		return
	}

	rc.cfg.log.WarnContext(ctx, "Rejecting runtime requests because the host is at its inbound concurrency limit",
		slog.Int("limit", inboundConcurrencyLimit),
		slog.Int64("rejected", rc.inboundRejected.Swap(0)),
	)
}

// inboundReadTimeout bounds how long a runtime-initiated request frame may take to arrive on an accepted stream before it is abandoned
const inboundReadTimeout = 30 * time.Second

// handleInbound reads one runtime request from a stream, dispatches it, and writes the response
func (rc *runtimeClient) handleInbound(ctx context.Context, admissionCtx context.Context, stream *webtransport.Stream, identity sessionIdentity) {
	defer wt.CloseStream(stream)

	// Idle streams stop reading with admission, while a decoded request keeps the session lifetime through execution
	stopRead := context.AfterFunc(admissionCtx, func() {
		stream.CancelRead(0)
	})
	req, err := protocol.ReadMessageWithTimeout(stream, inboundReadTimeout, protocol.MaxMessageSize)
	stopRead()
	if err != nil {
		// We cannot respond if we could not even read the request
		return
	}

	// Continue the runtime's distributed trace from the trace context carried on the request
	ctx = protocol.ExtractTraceContext(ctx, req)

	// Dispatch to the matching handler and write its response back on the same stream
	resp := rc.dispatchInbound(ctx, req, identity)
	// Bound response writes so an unresponsive runtime cannot stall graceful teardown
	_ = stream.SetWriteDeadline(time.Now().Add(rc.cfg.requestTimeout))
	err = protocol.WriteMessage(stream, resp)

	// Once admission stopped, the teardown closes the session as soon as the admitted handlers return, which would discard a response that is still in flight
	// The acknowledgement of a new drain is in the same position, since it starts that teardown right below
	drainAccepted := startsDrain(req, resp)
	if err == nil && (admissionCtx.Err() != nil || drainAccepted) {
		rc.awaitResponseRead(stream)
	}

	// An accepted drain starts its teardown only once the runtime read the acknowledgement, so the acknowledgement isn't lost when the session goes away
	if drainAccepted {
		rc.drain.Trigger()
	}
}

// startsDrain reports whether a response accepts a new administrative drain, which starts the host's teardown
func startsDrain(req *protocol.Envelope, resp *protocol.Envelope) bool {
	if req.Kind != protocol.KindHostDrain || resp.Kind != protocol.KindHostDrainResponse {
		return false
	}

	var ack protocol.HostDrainResponse
	err := resp.DecodePayload(&ack)
	return err == nil && !ack.AlreadyDraining
}

// awaitResponseRead waits until the runtime closes its side of a stream whose response was written, bounded by the request timeout
// The runtime closes its side only after it read the response, so the session can then close without discarding the response
// Writing the response only hands it to the QUIC stack, which drops any data the runtime hasn't received yet when the connection closes
func (rc *runtimeClient) awaitResponseRead(stream *webtransport.Stream) {
	// End the stream right after the response, then wait for the runtime to end its side
	_ = stream.Close()
	_ = stream.SetReadDeadline(time.Now().Add(rc.cfg.requestTimeout))
	var b [1]byte
	_, _ = stream.Read(b[:])
}

// dispatchInbound routes a runtime-initiated request to its handler
// The identity is the one assigned to the session the request arrived on
func (rc *runtimeClient) dispatchInbound(ctx context.Context, req *protocol.Envelope, identity sessionIdentity) *protocol.Envelope {
	// Reject requests stamped for a different session or host, mirroring the check the runtime applies to host requests
	// Each session is its own QUIC connection today, so this is defense in depth against a request meant for a superseded session
	if req.SessionID != "" && req.SessionID != identity.sessionID {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeSessionSuperseded, "session has been superseded"))
	}
	if req.HostID != "" && req.HostID != identity.hostID {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeHostMismatch, "request is for a different host"))
	}

	switch req.Kind {
	case protocol.KindExecuteAlarm:
		return rc.handleExecuteAlarm(ctx, req)
	case protocol.KindTerminateActor:
		return rc.handleTerminateActor(ctx, req)
	case protocol.KindJobFailed:
		return rc.handleJobFailed(ctx, req)
	case protocol.KindHostSnapshot:
		return rc.handleSnapshot(ctx, req)
	case protocol.KindHostDrain:
		return rc.handleDrain(ctx, req)
	default:
		return req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeBadRequest, "unknown message kind %q", req.Kind))
	}
}

func (rc *runtimeClient) handleExecuteAlarm(ctx context.Context, req *protocol.Envelope) *protocol.Envelope {
	// A host that registered no alarm handler cannot run alarms
	if rc.cfg.handlers.executeAlarm == nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "host does not handle alarms"))
	}

	// Decode the alarm to execute
	var payload protocol.ExecuteAlarmRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode execute alarm request"))
	}

	// Run the alarm locally
	// A structured error is relayed back so the runtime can decide to retry or drop it
	out, perr := rc.cfg.handlers.executeAlarm(ctx, payload)
	if perr != nil {
		return req.ErrorReply(perr)
	}

	// Report the execution result (such as the execution time) back to the runtime
	resp, err := req.ReplyWith(protocol.KindExecuteAlarmResponse, out)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode execute alarm response"))
	}
	return resp
}

func (rc *runtimeClient) handleJobFailed(ctx context.Context, req *protocol.Envelope) *protocol.Envelope {
	// A host that registered no JobFailed handler simply acknowledges, since the hook is best-effort
	if rc.cfg.handlers.jobFailed == nil {
		return req.Reply(protocol.KindJobFailedResponse, nil)
	}

	// Decode the dead-lettered job
	var payload protocol.JobFailedRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode job failed request"))
	}

	// Run the hook locally, relaying any structured failure for the runtime to log
	perr := rc.cfg.handlers.jobFailed(ctx, payload)
	if perr != nil {
		return req.ErrorReply(perr)
	}

	return req.Reply(protocol.KindJobFailedResponse, nil)
}

func (rc *runtimeClient) handleTerminateActor(ctx context.Context, req *protocol.Envelope) *protocol.Envelope {
	// A host with no termination handler cannot honor the request
	if rc.cfg.handlers.terminateActor == nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "host does not handle actor termination"))
	}

	// Decode which actor to terminate
	var payload protocol.TerminateActorRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode terminate actor request"))
	}

	// Halt the actor locally and acknowledge, relaying any structured failure
	out, perr := rc.cfg.handlers.terminateActor(ctx, payload)
	if perr != nil {
		return req.ErrorReply(perr)
	}

	// Report whether the actor was active, so the caller can tell a halt apart from a no-op
	resp, err := req.ReplyWith(protocol.KindTerminateActorResponse, out)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode terminate actor response"))
	}
	return resp
}

func (rc *runtimeClient) handleSnapshot(ctx context.Context, req *protocol.Envelope) *protocol.Envelope {
	// A host with no snapshot handler cannot report its activations
	if rc.cfg.handlers.snapshot == nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "host does not handle snapshots"))
	}

	// Decode the page to return
	var payload protocol.HostSnapshotRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode host snapshot request"))
	}

	// Take the snapshot locally
	out, perr := rc.cfg.handlers.snapshot(ctx, payload)
	if perr != nil {
		return req.ErrorReply(perr)
	}

	resp, err := req.ReplyWith(protocol.KindHostSnapshotResponse, out)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode host snapshot response"))
	}
	return resp
}

// handleDrain accepts an administrative drain request
// It only records the drain: the teardown starts once handleInbound has written the acknowledgement
func (rc *runtimeClient) handleDrain(ctx context.Context, req *protocol.Envelope) *protocol.Envelope {
	// Decode the drain parameters
	var payload protocol.HostDrainRequest
	err := req.DecodePayload(&payload)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode host drain request"))
	}

	// Record the drain, which from now on keeps the host from reattaching
	timeout := time.Duration(max(payload.TimeoutMs, 0)) * time.Millisecond
	already, err := rc.drain.Accept(timeout)
	if err != nil {
		return req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeHostUnavailable, "cannot accept the drain: %v", err))
	}
	if already {
		rc.cfg.log.InfoContext(ctx, "Received a drain request while the host is already draining", slog.String("reason", payload.Reason))
	} else {
		rc.cfg.log.WarnContext(ctx, "Host drain requested by an administrator", slog.String("reason", payload.Reason), slog.Duration("timeout", timeout))
	}

	resp, err := req.ReplyWith(protocol.KindHostDrainResponse, protocol.HostDrainResponse{AlreadyDraining: already})
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode host drain response"))
	}
	return resp
}

// beginTeardown decides whether a session that stopped serving must run the graceful teardown, which it does when shuttingDown is set or a drain was accepted
// It returns the timeout that bounds the drain of local actors, which is zero for a shutdown
func (rc *runtimeClient) beginTeardown(shuttingDown bool) (teardown bool, timeout time.Duration) {
	if !shuttingDown && !rc.drain.Accepted() {
		return false, 0
	}

	_, timeout = rc.drain.BeginStopping()
	return true, timeout
}

// doRequest sends a host-to-runtime request on a new stream at the session's protocol version and decodes the response into out
func (rc *runtimeClient) doRequest(ctx context.Context, kind string, payload any, out any) error {
	return rc.doRequestVersion(ctx, 0, kind, payload, out)
}

// doRequestVersion sends a host-to-runtime request on a new stream and decodes the response into out
// A zero version stamps the session's protocol version, which binds the request to the session, and only a conversion renewal uses another one
func (rc *runtimeClient) doRequestVersion(ctx context.Context, version uint16, kind string, payload any, out any) (err error) {
	// Span the host-to-runtime call as a client span before propagating the trace context to the runtime
	ctx, span := tracing.Start(ctx, "rpc.runtime."+kind,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(tracing.RPCKind(kind)),
	)
	defer func() {
		tracing.End(span, err)
	}()

	// Snapshot the live session and identity
	// Without a session there is nowhere to send the request
	session, hostID, sessionID, sessionVersion, _ := rc.sessionSnapshot()
	if session == nil {
		return errNotConnected
	}
	if version == 0 {
		version = sessionVersion
	}

	// Build the request and stamp our identity so the runtime can reject it if our session was superseded
	req, err := protocol.NewRequest(kind, payload)
	if err != nil {
		return err
	}
	req.ProtocolVersion = version
	req.HostID = hostID
	req.SessionID = sessionID

	// Propagate the active trace context so the runtime continues the same distributed trace
	protocol.InjectTraceContext(ctx, req)

	// Each request gets its own stream, which WebTransport multiplexes over the connection
	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		return fmt.Errorf("failed to open stream to runtime: %w", err)
	}
	defer wt.CloseStream(stream)

	// Send the request and wait for the correlated response
	resp, err := protocol.RoundTrip(ctx, stream, req)
	if err != nil {
		return err
	}

	// Surface a structured runtime error as the returned error
	perr, isErr := resp.AsError()
	if isErr {
		return perr
	}

	// Decode the success payload when the caller wants it
	if out != nil {
		err = resp.DecodePayload(out)
		if err != nil {
			return fmt.Errorf("failed to decode response: %w", err)
		}
	}
	return nil
}

// sendStartDrain notifies the runtime that this host is starting to drain while keeping its active placements intact
func (rc *runtimeClient) sendStartDrain(session *webtransport.Session, hostID string, sessionID string, drainTimeout time.Duration) {
	if session.Context().Err() != nil {
		return
	}

	ctx, cancel := context.WithTimeout(session.Context(), rc.cfg.requestTimeout)
	defer cancel()

	req, err := protocol.NewRequest(protocol.KindStartDrain, protocol.StartDrainRequest{
		DrainTimeoutMs: drainTimeout.Milliseconds(),
	})
	if err != nil {
		return
	}
	req.HostID = hostID
	req.SessionID = sessionID

	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		return
	}
	defer wt.CloseStream(stream)

	_, _ = protocol.RoundTrip(ctx, stream, req)
}

// watchMidDrainExpiry watches for session loss during onDrain and abandons remaining actors if the health check deadline expires before draining completes
func (rc *runtimeClient) watchMidDrainExpiry(session *webtransport.Session, healthDeadline time.Duration) func() {
	done := make(chan struct{})
	go func() {
		select {
		case <-session.Context().Done():
		case <-done:
			return
		}

		rc.mu.RLock()
		lastCheck := rc.lastHealthCheck
		expired := rc.registrationExpired
		rc.mu.RUnlock()

		remaining := time.Duration(0)
		if !expired {
			remaining = max(time.Duration(0), healthDeadline-rc.cfg.clock.Since(lastCheck))
		}

		t := rc.cfg.clock.NewTimer(remaining)
		select {
		case <-t.C():
			rc.mu.Lock()
			rc.hostID = ""
			rc.mu.Unlock()
			if rc.cfg.onIdentityReset != nil {
				rc.cfg.onIdentityReset()
			}
		case <-done:
			t.Stop()
		}
	}()
	return func() {
		close(done)
	}
}

// sendUnregister sends a best-effort final unregister once all local actors and inbound turns have finished draining
func (rc *runtimeClient) sendUnregister(session *webtransport.Session, hostID string, sessionID string) {
	ctx, cancel := context.WithTimeout(context.Background(), rc.cfg.requestTimeout)
	defer cancel()

	req, err := protocol.NewRequest(protocol.KindUnregisterHost, protocol.UnregisterHostRequest{})
	if err != nil {
		return
	}
	req.HostID = hostID
	req.SessionID = sessionID

	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		return
	}
	defer wt.CloseStream(stream)

	_, _ = protocol.RoundTrip(ctx, stream, req)
}

// LookupActor resolves the placement of an actor through the runtime
func (rc *runtimeClient) LookupActor(ctx context.Context, req protocol.LookupActorRequest) (protocol.LookupActorResponse, error) {
	var out protocol.LookupActorResponse
	err := rc.doRequest(ctx, protocol.KindLookupActor, req, &out)
	return out, err
}

// RemoveActor notifies the runtime that an actor has been deactivated on this host
func (rc *runtimeClient) RemoveActor(ctx context.Context, req protocol.RemoveActorRequest) error {
	return rc.doRequest(ctx, protocol.KindRemoveActor, req, nil)
}

// GetState retrieves an actor's persistent state through the runtime
func (rc *runtimeClient) GetState(ctx context.Context, req protocol.GetStateRequest) (protocol.GetStateResponse, error) {
	var out protocol.GetStateResponse
	err := rc.doRequest(ctx, protocol.KindGetState, req, &out)
	return out, err
}

// SetState stores an actor's persistent state through the runtime
func (rc *runtimeClient) SetState(ctx context.Context, req protocol.SetStateRequest) error {
	return rc.doRequest(ctx, protocol.KindSetState, req, nil)
}

// DeleteState removes an actor's persistent state through the runtime
func (rc *runtimeClient) DeleteState(ctx context.Context, req protocol.DeleteStateRequest) error {
	return rc.doRequest(ctx, protocol.KindDeleteState, req, nil)
}

// ListStates lists the actors of a type that have persistent state stored, through the runtime
func (rc *runtimeClient) ListStates(ctx context.Context, req protocol.ListStatesRequest) (protocol.ListStatesResponse, error) {
	var out protocol.ListStatesResponse
	err := rc.doRequest(ctx, protocol.KindListStates, req, &out)
	return out, err
}

// GetAlarm retrieves an alarm through the runtime
func (rc *runtimeClient) GetAlarm(ctx context.Context, req protocol.GetAlarmRequest) (protocol.GetAlarmResponse, error) {
	var out protocol.GetAlarmResponse
	err := rc.doRequest(ctx, protocol.KindGetAlarm, req, &out)
	return out, err
}

// SetAlarm creates or replaces an alarm through the runtime
func (rc *runtimeClient) SetAlarm(ctx context.Context, req protocol.SetAlarmRequest) error {
	return rc.doRequest(ctx, protocol.KindSetAlarm, req, nil)
}

// DeleteAlarm removes an alarm through the runtime
func (rc *runtimeClient) DeleteAlarm(ctx context.Context, req protocol.DeleteAlarmRequest) error {
	return rc.doRequest(ctx, protocol.KindDeleteAlarm, req, nil)
}

// DispatchJob creates a job through the runtime
func (rc *runtimeClient) DispatchJob(ctx context.Context, req protocol.DispatchJobRequest) (protocol.DispatchJobResponse, error) {
	var out protocol.DispatchJobResponse
	err := rc.doRequest(ctx, protocol.KindDispatchJob, req, &out)
	return out, err
}

// GetJob retrieves a job through the runtime
func (rc *runtimeClient) GetJob(ctx context.Context, req protocol.GetJobRequest) (protocol.GetJobResponse, error) {
	var out protocol.GetJobResponse
	err := rc.doRequest(ctx, protocol.KindGetJob, req, &out)
	return out, err
}

// ListJobs lists the jobs for an actor through the runtime
func (rc *runtimeClient) ListJobs(ctx context.Context, req protocol.ListJobsRequest) (protocol.ListJobsResponse, error) {
	var out protocol.ListJobsResponse
	err := rc.doRequest(ctx, protocol.KindListJobs, req, &out)
	return out, err
}

// RetryJob re-dispatches a dead-lettered job through the runtime
func (rc *runtimeClient) RetryJob(ctx context.Context, req protocol.RetryJobRequest) (protocol.RetryJobResponse, error) {
	var out protocol.RetryJobResponse
	err := rc.doRequest(ctx, protocol.KindRetryJob, req, &out)
	return out, err
}

// DeleteJob removes a dead-lettered job's record through the runtime
func (rc *runtimeClient) DeleteJob(ctx context.Context, req protocol.DeleteJobRequest) error {
	return rc.doRequest(ctx, protocol.KindDeleteJob, req, nil)
}

// setSession records the active session, its negotiated identity, and its protocol version
func (rc *runtimeClient) setSession(session *webtransport.Session, hostID string, sessionID string, healthDeadline time.Duration, version uint16) {
	runtimeAlg := sessionRuntimeAlgorithm(session)

	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.stopDisconnectWatcherLocked()
	rc.session = session
	rc.hostID = hostID
	rc.sessionID = sessionID
	rc.sessionVersion = version
	rc.sessionRuntimeAlg = runtimeAlg
	rc.sessionGen++
	rc.lastHealthCheck = rc.cfg.clock.Now()
	rc.healthDeadline = healthDeadline
	rc.registrationExpired = false
}

func (rc *runtimeClient) noteHealthCheck() {
	rc.mu.Lock()
	rc.lastHealthCheck = rc.cfg.clock.Now()
	rc.mu.Unlock()
}

func (rc *runtimeClient) markRegistrationExpired() {
	rc.mu.Lock()
	rc.registrationExpired = true
	rc.mu.Unlock()
}

func (rc *runtimeClient) stopDisconnectWatcher() {
	rc.mu.Lock()
	rc.stopDisconnectWatcherLocked()
	rc.mu.Unlock()
}

func (rc *runtimeClient) stopDisconnectWatcherLocked() {
	if rc.disconnectStop != nil {
		close(rc.disconnectStop)
		rc.disconnectStop = nil
	}
}

// clearSession clears the active session and starts a timer so actors are abandoned if the registration expires before reconnecting
func (rc *runtimeClient) clearSession() {
	rc.identityMu.Lock()
	defer rc.identityMu.Unlock()

	rc.mu.Lock()
	rc.stopDisconnectWatcherLocked()
	rc.session = nil
	rc.sessionID = ""
	if rc.hostID == "" || rc.drain.Accepted() {
		rc.registrationExpired = false
		rc.mu.Unlock()
		return
	}

	if rc.registrationExpired {
		rc.registrationExpired = false
		rc.hostID = ""
		rc.mu.Unlock()
		if rc.cfg.onIdentityReset != nil {
			rc.cfg.onIdentityReset()
		}
		return
	}

	deadline := rc.healthDeadline
	if deadline <= time.Second {
		deadline = components.DefaultHostHealthCheckDeadline
	}
	remaining := max(time.Duration(0), deadline-rc.cfg.clock.Since(rc.lastHealthCheck))
	gen := rc.sessionGen
	stopCh := make(chan struct{})
	rc.disconnectStop = stopCh
	rc.mu.Unlock()

	t := rc.cfg.clock.NewTimer(remaining)
	go func() {
		select {
		case <-t.C():
			rc.expireDisconnected(gen)
		case <-stopCh:
			t.Stop()
		}
	}()
}

// expireDisconnected drops local actors and clears the host ID once the disconnected host's provider registration has expired
func (rc *runtimeClient) expireDisconnected(gen uint64) {
	rc.identityMu.Lock()
	defer rc.identityMu.Unlock()

	rc.mu.Lock()
	if rc.session != nil || rc.sessionGen != gen || rc.hostID == "" {
		rc.mu.Unlock()
		return
	}

	rc.hostID = ""
	rc.disconnectStop = nil
	rc.mu.Unlock()

	rc.cfg.log.Warn("Disconnected longer than health check deadline; abandoning local actors")
	if rc.cfg.onIdentityReset != nil {
		rc.cfg.onIdentityReset()
	}
}

// snapshot returns the current session and identity under the lock
func (rc *runtimeClient) snapshot() (*webtransport.Session, string, string) {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	return rc.session, rc.hostID, rc.sessionID
}

// sessionSnapshot returns the current session, its identity, its protocol version, and the algorithm of the runtime's certificate on it, under the lock
func (rc *runtimeClient) sessionSnapshot() (*webtransport.Session, string, string, uint16, ca.Algorithm) {
	rc.mu.RLock()
	defer rc.mu.RUnlock()
	return rc.session, rc.hostID, rc.sessionID, rc.sessionVersion, rc.sessionRuntimeAlg
}

// backoffDelay returns an exponential backoff with jitter, capped at the configured maximum
func (rc *runtimeClient) backoffDelay(attempt int) time.Duration {
	attempt = utils.PositiveOr(attempt, 1)

	// Exponential growth capped at maxBackoff, bounding the shift to avoid overflow
	shift := min(attempt-1, 16)
	delay := rc.cfg.minBackoff << shift
	if delay <= 0 || delay > rc.cfg.maxBackoff {
		delay = rc.cfg.maxBackoff
	}

	// Apply jitter in the range [0.8, 1.2)
	// #nosec G404 -- not security-sensitive
	jitter := 0.8 + rand.Float64()*0.4
	return time.Duration(float64(delay) * jitter)
}
