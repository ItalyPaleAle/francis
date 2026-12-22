package peer

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/italypaleale/go-kit/utils"
	"github.com/quic-go/webtransport-go"
	"go.opentelemetry.io/otel/trace"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tracing"
	"github.com/italypaleale/francis/internal/types"
	"github.com/italypaleale/francis/internal/wt"
	"github.com/italypaleale/francis/protocol"
)

// InvokeHandler executes an object invocation for an actor owned by this host
// It returns the encoded result, or a structured error such as actor_halted or invoke_failed
type InvokeHandler func(ctx context.Context, req protocol.InvokeActorRequest) (protocol.InvokeActorResponse, *protocol.Error)

// StreamHandler executes a stream invocation for an actor owned by this host
// It reads the request body from body and writes the response to w, returning a structured error if the invocation fails
type StreamHandler func(ctx context.Context, req protocol.InvokeActorRequest, body io.Reader, w actor.StreamResponseWriter) *protocol.Error

// ServerConfig configures a Server
type ServerConfig struct {
	// Bind is the address and port the peer server listens on
	Bind string
	// TLSConfig is the server TLS configuration
	TLSConfig *tls.Config
	// IdleTimeout closes a session after it has been idle this long
	IdleTimeout time.Duration
	// MaxInFlightRequests bounds how many invocations a single peer session processes concurrently
	// Invocations past the limit are rejected in-band with a retryable overloaded error
	// If not positive, defaultMaxInFlightRequests is used
	MaxInFlightRequests int
	// MaxRequestBodySize caps the size of a streamed invocation request body, bounding the memory a single invocation can consume
	// A body exceeding it fails the invocation rather than being read unbounded
	// If not positive, defaultMaxRequestBodySize is used
	MaxRequestBodySize int64
	// Handler runs object invocations
	// If nil, object invocation is unsupported
	Handler InvokeHandler
	// StreamHandler runs stream invocations
	// If nil, stream invocation is unsupported
	StreamHandler StreamHandler
	// Log is the slog logger
	Log *slog.Logger

	// HostID returns this host's current runtime-assigned ID, used to reject invocations aimed at a stale placement
	HostID func() string

	// Draining reports whether the host is gracefully shutting down
	// While draining, new invocations are rejected with a retry-later error so callers re-resolve to the actor's next placement
	// If nil, the host is never considered draining
	Draining func() bool

	// ManagementHandler serves management requests, whose kinds start with protocol.PeerManagementKindPrefix, and returns the reply envelope
	// Management requests are served while the host is draining, since they are how the host is inspected and drained
	// If nil, management requests are rejected like any other unexpected kind
	ManagementHandler func(ctx context.Context, req *protocol.Envelope) *protocol.Envelope

	// ManagementResponseWritten runs after the bounded response write, allowing drain acknowledgements to precede shutdown
	ManagementResponseWritten func(req *protocol.Envelope, resp *protocol.Envelope)
}

// Server accepts host-to-host actor invocations over WebTransport
type Server struct {
	cfg ServerConfig
	// lastInvocation is when an invocation for this host last arrived, in Unix nanoseconds
	lastInvocation atomic.Int64
}

// NewServer returns a Server with defaults filled in
func NewServer(cfg ServerConfig) *Server {
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	cfg.IdleTimeout = utils.PositiveOr(cfg.IdleTimeout, defaultIdleTimeout)
	cfg.MaxInFlightRequests = utils.PositiveOr(cfg.MaxInFlightRequests, defaultMaxInFlightRequests)
	cfg.MaxRequestBodySize = utils.PositiveOr(cfg.MaxRequestBodySize, defaultMaxRequestBodySize)

	return &Server{
		cfg: cfg,
	}
}

// Run starts the peer WebTransport server and blocks until the context is canceled
func (s *Server) Run(ctx context.Context) error {
	mux := http.NewServeMux()

	// Allow a few streams beyond the in-flight limit so the server can still accept and reject excess invocations in-band, rather than stalling new streams at the QUIC layer
	maxStreams := int64(s.cfg.MaxInFlightRequests + inFlightStreamBuffer)
	srv := wt.NewServer(s.cfg.Bind, s.cfg.TLSConfig, mux,
		wt.WithMaxIdleTimeout(s.cfg.IdleTimeout),
		wt.WithMaxIncomingStreams(maxStreams),
	)

	// Health endpoint for liveness probes over plain HTTP/3
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	// WebTransport endpoint that other hosts dial to invoke actors
	// The peer is authenticated by the TLS layer, which requires and verifies a host workload certificate before the upgrade completes
	mux.HandleFunc(protocol.PeerConnectPath, func(w http.ResponseWriter, r *http.Request) {
		session, rErr := srv.Upgrade(w, r)
		if rErr != nil {
			s.cfg.Log.WarnContext(r.Context(), "Failed to upgrade peer WebTransport session", slog.Any("error", rErr))
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		go s.serveSession(ctx, session)
	})

	// Bind before serving so shutdown never races WebTransport's internal startup bookkeeping
	udpAddr, err := net.ResolveUDPAddr("udp", s.cfg.Bind)
	if err != nil {
		return fmt.Errorf("error resolving peer WebTransport bind address: %w", err)
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return fmt.Errorf("error listening for peer WebTransport connections: %w", err)
	}
	defer conn.Close()

	s.cfg.Log.InfoContext(ctx, "Peer WebTransport server started", slog.String("bind", s.cfg.Bind))

	// Coordinate startup and shutdown so Close cannot race Serve and active peers receive a clean connection close
	serveErr, closeErr := wt.ServeWithContext(ctx, srv, conn)
	if closeErr != nil {
		s.cfg.Log.WarnContext(ctx, "Peer WebTransport server shutdown error", slog.Any("error", closeErr))
	}

	// A closed packet connection is the expected result of context-driven shutdown
	switch {
	case ctx.Err() != nil:
		return nil
	case wt.IsServeError(serveErr):
		return fmt.Errorf("error running peer WebTransport server: %w", serveErr)
	}

	return nil
}

// LastInvocation returns when an invocation for this host last arrived, or the Unix epoch if none did
func (s *Server) LastInvocation() time.Time {
	return time.Unix(0, s.lastInvocation.Load())
}

// serveSession dispatches each stream of a peer session as an independent invocation
func (s *Server) serveSession(ctx context.Context, session *webtransport.Session) {
	sessCtx := session.Context()

	// Close the session if the host shuts down
	go func() {
		select {
		case <-ctx.Done():
			_ = session.CloseWithError(0, "host shutting down")
		case <-sessCtx.Done():
			// Noop
		}
	}()

	// inFlight is a per-session semaphore that bounds how many invocations this session processes concurrently
	// The QUIC server admits a few more streams than this so the excess can be rejected in-band
	inFlight := make(chan struct{}, s.cfg.MaxInFlightRequests)

	// Extract the authenticated caller host identity from the mTLS peer certificate once per session
	var callerHostID string
	peerCerts := session.SessionState().ConnectionState.TLS.PeerCertificates
	if len(peerCerts) > 0 {
		callerHostID, _ = ca.HostIDFromCert(peerCerts[0])
	}

	// Each invocation arrives on its own stream and is handled concurrently
	for {
		stream, err := session.AcceptStream(sessCtx)
		if err != nil {
			return
		}

		// The stream's context is canceled when the caller abandons the invocation or the session closes, so a handler never outlives its caller
		go s.handleStream(types.WithCallerHostID(stream.Context(), callerHostID), stream, inFlight)
	}
}

const (
	// requestReadTimeout bounds how long the invocation metadata frame may take to arrive on an accepted stream before it is abandoned
	// It only covers the metadata frame: ReadMessageWithTimeout clears the deadline before any trailing request body is streamed
	requestReadTimeout = 30 * time.Second

	// drainingRetryAfter is the retry-after hint returned when a draining host rejects a new invocation
	// It is only a hint: the caller re-resolves through the runtime, which returns its own retry-after for the actor's next placement
	drainingRetryAfter = 500 * time.Millisecond

	// defaultMaxInFlightRequests bounds how many invocations a single peer session processes concurrently when none is configured
	defaultMaxInFlightRequests = 100

	// inFlightStreamBuffer is how many streams beyond the in-flight limit the QUIC server still admits, leaving room to reject excess invocations in-band instead of stalling them at the transport layer
	inFlightStreamBuffer = 8

	// overloadRetryAfter is the retry-after hint returned when a session is already at its in-flight limit
	overloadRetryAfter = 100 * time.Millisecond

	// defaultMaxRequestBodySize caps a streamed invocation request body when none is configured
	defaultMaxRequestBodySize = 16 << 20 // 16 MiB
)

// handleStream reads one invocation from a stream, validates it, and dispatches by invocation mode
// inFlight bounds concurrent invocation handling for the session: a stream that cannot claim a slot is rejected with a retryable overloaded error
func (s *Server) handleStream(ctx context.Context, stream *webtransport.Stream, inFlight chan struct{}) {
	defer wt.CloseStream(stream)

	// Read the invocation metadata frame
	// For stream invocation the request body follows it on the same stream
	req, err := protocol.ReadMessageWithTimeout(stream, requestReadTimeout, protocol.MaxMessageSize)
	if err != nil {
		return
	}

	// Continue the caller's distributed trace from the trace context carried on the request
	ctx = protocol.ExtractTraceContext(ctx, req)

	// Management requests take their own path, ahead of the invocation checks, so they are served even while the host is draining
	if s.cfg.ManagementHandler != nil && strings.HasPrefix(req.Kind, protocol.PeerManagementKindPrefix) {
		s.handleManagement(ctx, stream, req, inFlight)
		return
	}

	// Open a server span for the execution on this host
	ctx, span := tracing.Start(ctx, "rpc.peer.invoke",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()

	// The only message a peer sends is an actor invocation
	if req.Kind != protocol.KindInvokeActor {
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeBadRequest, "unexpected message kind %q", req.Kind)))
		return
	}

	// Decode the invocation metadata
	var payload protocol.InvokeActorRequest
	err = req.DecodePayload(&payload)
	if err != nil {
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeBadRequest, "failed to decode invocation request")))
		return
	}

	// Tag the span with the resolved actor target now that the metadata is decoded
	span.SetAttributes(
		tracing.ActorType(payload.ActorType),
		tracing.ActorID(payload.ActorID),
		tracing.ActorMethod(payload.Method),
	)

	// Reject an unknown invocation mode right away
	if !payload.Mode.IsValid() {
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeBadRequest, "invalid invocation mode %d", payload.Mode)))
		return
	}

	// Reject invocations meant for a different host or arriving when this host holds no live registration
	if s.cfg.HostID != nil {
		hostID := s.cfg.HostID()
		if hostID == "" || (payload.TargetHostID != "" && payload.TargetHostID != hostID) {
			_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeHostMismatch, "invocation is for a different host")))
			return
		}
	}

	// The caller resolved this host's placement just before invoking it, so it may keep using that placement for a while
	s.lastInvocation.Store(time.Now().UnixNano())

	// Reject a new invocation while the host is draining, so the caller re-resolves to the actor's next placement
	// In-flight invocations that started before draining keep running on their own goroutines and finish normally
	if s.cfg.Draining != nil && s.cfg.Draining() {
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeHostDraining, "host is draining").WithRetryAfter(drainingRetryAfter)))
		return
	}

	// Claim an in-flight slot for the duration of the actual invocation
	// If the session is already at its limit, reject with a retryable overloaded error so the caller backs off and re-resolves
	select {
	case inFlight <- struct{}{}:
	default:
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeOverloaded, "host has too many in-flight requests").WithRetryAfter(overloadRetryAfter)))
		return
	}
	releaseSlot := sync.OnceFunc(func() {
		<-inFlight
	})
	defer releaseSlot()

	// Dispatch by invocation mode
	// Object responses are a single frame, stream responses carry a trailing body
	switch payload.Mode {
	case protocol.InvocationModeObject:
		// The slot is freed before the reply is written, so a caller that has received a reply can count on its capacity being back for the next invocation
		resp := s.handleObject(ctx, req, payload)
		releaseSlot()
		_ = protocol.WriteMessage(stream, resp)
	case protocol.InvocationModeStream:
		s.handleStreamInvoke(ctx, stream, req, payload)
	default:
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewErrorf(protocol.ErrCodeInvokeModeUnsupported, "unsupported invocation mode %d", payload.Mode)))
	}
}

// handleManagement serves one management request, which counts against the session's in-flight bound like an invocation
func (s *Server) handleManagement(ctx context.Context, stream *webtransport.Stream, req *protocol.Envelope, inFlight chan struct{}) {
	ctx, span := tracing.Start(ctx, "rpc.peer.mgmt",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()

	// Claim an in-flight slot, rejecting with a retryable overloaded error when the session is at its limit
	select {
	case inFlight <- struct{}{}:
		defer func() { <-inFlight }()
	default:
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeOverloaded, "host has too many in-flight requests").WithRetryAfter(overloadRetryAfter)))
		return
	}

	// A handler that returns nothing is a bug, which still gets a reply so the caller is not left waiting
	resp := s.cfg.ManagementHandler(ctx, req)
	if resp == nil {
		resp = req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "management request produced no response"))
	}
	// Bound the reply so an unresponsive caller cannot prevent an accepted drain from starting
	_ = stream.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_ = protocol.WriteMessage(stream, resp)

	// Close both directions before teardown can reset an acknowledgement still registered with the session
	wt.CloseStream(stream)
	if s.cfg.ManagementResponseWritten != nil {
		s.cfg.ManagementResponseWritten(req, resp)
	}
}

// handleObject runs an object invocation and returns the response envelope
func (s *Server) handleObject(ctx context.Context, req *protocol.Envelope, payload protocol.InvokeActorRequest) *protocol.Envelope {
	// An actor type that does not implement object invocation cannot be called this way
	if s.cfg.Handler == nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInvokeModeUnsupported, "object invocation is not supported"))
	}

	// Run the actor locally and relay any structured failure back to the caller
	out, perr := s.cfg.Handler(ctx, payload)
	if perr != nil {
		return req.ErrorReply(perr)
	}

	// Return the encoded result
	resp, err := req.ReplyWith(protocol.KindInvokeActorResponse, out)
	if err != nil {
		return req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode invocation response"))
	}

	return resp
}

// handleStreamInvoke runs a stream invocation, reading the request body from the stream and writing the response metadata followed by the response body
func (s *Server) handleStreamInvoke(ctx context.Context, stream *webtransport.Stream, req *protocol.Envelope, payload protocol.InvokeActorRequest) {
	// An actor type that does not implement stream invocation cannot be called this way
	if s.cfg.StreamHandler == nil {
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeInvokeModeUnsupported, "stream invocation is not supported")))
		return
	}

	// The remaining bytes on the stream are the request body (capped to prevent unbound memory usage)
	// The handler writes the response through w
	// w emits the response metadata frame on its first Write, so the content type can be set before any body bytes are produced
	body := newMaxBytesReader(stream, s.cfg.MaxRequestBodySize)
	w := &peerStreamWriter{stream: stream, req: req}
	perr := s.cfg.StreamHandler(ctx, payload, body, w)
	if perr != nil {
		// If the response metadata frame has not been sent yet, we can still report the structured error in-band
		if !w.flushed {
			_ = protocol.WriteMessage(stream, req.ErrorReply(perr))
			return
		}

		// The body has already started, so a clean close would look to the caller like a complete response
		// Reset the send side instead, which the caller observes as a read error (ErrStreamReset)
		stream.CancelWrite(streamErrorHandlerFailed)
		return
	}

	// A handler that returned without writing anything produces an empty (no-content) response
	if !w.flushed {
		respEnv, err := req.ReplyWith(protocol.KindInvokeActorResponse, protocol.InvokeActorResponse{NoContent: true})
		if err != nil {
			_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewError(protocol.ErrCodeInternal, "failed to encode invocation response")))
			return
		}

		_ = protocol.WriteMessage(stream, respEnv)
	}
}
