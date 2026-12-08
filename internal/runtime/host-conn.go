package runtime

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/quic-go/webtransport-go"
	"go.opentelemetry.io/otel/trace"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tracing"
	"github.com/italypaleale/francis/internal/wt"
	"github.com/italypaleale/francis/protocol"
)

// Session error codes used when the runtime closes a host's WebTransport session
const (
	// sessionErrorSuperseded is sent when a session is superseded by a newer one for the same host
	sessionErrorSuperseded webtransport.SessionErrorCode = 1
	// sessionErrorShutdown is sent when the runtime is shutting down
	sessionErrorShutdown webtransport.SessionErrorCode = 2
)

// hostConn represents a single connected host and its active WebTransport session
// One hostConn corresponds to one QUIC connection
// A reconnect produces a new hostConn that supersedes the previous one for the same host ID
type hostConn struct {
	session   *webtransport.Session
	hostID    string
	sessionID string
	address   string

	protocolVersion uint16

	// peerAlgorithm is the algorithm of the certificate the host presented on this connection, empty for a bootstrap that presented none
	peerAlgorithm ca.Algorithm
	// tlsGroup is the key exchange group the connection negotiated
	tlsGroup tls.CurveID
	// pinnedAlgorithms lists the algorithms of the roots the host reported it pins
	pinnedAlgorithms []string

	// actorTypes holds the host's advertised actor type configuration
	// It is stored as an atomic pointer to an immutable slice
	actorTypes atomic.Pointer[[]protocol.ActorHostType]

	// draining is set when a graceful UnregisterHost is in progress
	// While draining the host must not be selected for new placement or alarm work
	draining atomic.Bool

	// registered records that this connection entered HostManager, so dispatch rejects it once superseded or removed
	registered atomic.Bool

	// recordedLevel is the host's feature level last recorded with the provider for this session
	// Health checks only send the level to the provider when it differs, since a changed level is the only time a health check can raise the floor
	recordedLevel atomic.Int64

	log *slog.Logger
}

// ID returns the stable host ID
func (c *hostConn) ID() string {
	return c.hostID
}

// SessionID returns the runtime-generated session ID used to detect superseded sessions
func (c *hostConn) SessionID() string {
	return c.sessionID
}

// IsDraining reports whether the host is gracefully draining
func (c *hostConn) IsDraining() bool {
	return c.draining.Load()
}

// setDraining marks the host as draining
func (c *hostConn) setDraining() {
	c.draining.Store(true)
}

// featureLevel returns the host's feature level last recorded with the provider for this session
func (c *hostConn) featureLevel() components.FeatureLevel {
	return components.FeatureLevel(c.recordedLevel.Load())
}

// setFeatureLevel records the host's feature level once the provider has stored it
func (c *hostConn) setFeatureLevel(level components.FeatureLevel) {
	c.recordedLevel.Store(int64(level))
}

// close terminates the host's WebTransport session with the given error code
func (c *hostConn) close(code webtransport.SessionErrorCode, msg string) {
	if c.session == nil {
		return
	}

	_ = c.session.CloseWithError(code, msg)
}

// usesLegacyCredentials reports whether the session uses protocol v1 or an Ed25519 client certificate
// Bootstrapped v2 sessions present no client certificate and receive an ML-DSA-87 workload certificate, so they remain open when Ed25519 is retired
func (c *hostConn) usesLegacyCredentials() bool {
	return c.protocolVersion < protocol.ProtocolVersionV2 || c.peerAlgorithm == ca.AlgorithmEd25519
}

// setActorTypes replaces the host's advertised actor type configuration with an immutable snapshot
func (c *hostConn) setActorTypes(types []protocol.ActorHostType) {
	c.actorTypes.Store(&types)
}

// actorTypeConfig returns the host's advertised configuration for an actor type
func (c *hostConn) actorTypeConfig(actorType string) (protocol.ActorHostType, bool) {
	types := c.actorTypes.Load()
	if types == nil {
		return protocol.ActorHostType{}, false
	}

	for _, at := range *types {
		if at.ActorType == actorType {
			return at, true
		}
	}

	return protocol.ActorHostType{}, false
}

// sendRequest opens a new bi-directional stream to the host, writes the request, and reads the response
// It is used for runtime-initiated operations such as ExecuteAlarm
// The caller's context bounds the round-trip
func (c *hostConn) sendRequest(ctx context.Context, env *protocol.Envelope) (resp *protocol.Envelope, err error) {
	// Stamp the host identity and session so the host can reject a request meant for a superseded session
	env.HostID = c.hostID
	env.SessionID = c.sessionID

	// Span the runtime-initiated call as a client span before propagating the trace context to the host
	ctx, span := tracing.Start(ctx, "rpc.host."+env.Kind,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			tracing.RPCKind(env.Kind),
			tracing.HostID(c.hostID),
		),
	)
	defer func() {
		tracing.End(span, err)
	}()

	// Propagate the active trace context so the host continues the same distributed trace
	protocol.InjectTraceContext(ctx, env)

	stream, err := c.session.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open stream to host: %w", err)
	}
	defer wt.CloseStream(stream)

	resp, err = protocol.RoundTrip(ctx, stream, env)
	return resp, err
}
