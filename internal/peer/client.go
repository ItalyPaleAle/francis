package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/italypaleale/go-kit/utils"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/webtransport-go"
	"go.opentelemetry.io/otel/trace"

	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tracing"
	"github.com/italypaleale/francis/internal/wt"
	"github.com/italypaleale/francis/protocol"
)

// defaultDialTimeout bounds how long a single peer dial may take
const defaultDialTimeout = 15 * time.Second

// defaultIdleTimeout closes a pooled peer session after it has been idle this long
// A session stays open across repeated calls and is reclaimed once it goes quiet
const defaultIdleTimeout = 60 * time.Second

// retiredSessionGrace is how long retired sessions remain open for in-flight calls to finish
const retiredSessionGrace = 30 * time.Second

// errClientClosed is returned by session acquisition once the client has been closed
var errClientClosed = errors.New("peer client is closed")

// ClientConfig configures a Client
type ClientConfig struct {
	// TLSConfig is the client TLS configuration, which must advertise the HTTP/3 ALPN and present the host's workload certificate for mutual authentication
	TLSConfig *tls.Config
	// DialTimeout bounds a single peer dial
	DialTimeout time.Duration
	// IdleTimeout closes a pooled session after it has been idle this long
	IdleTimeout time.Duration
	// Log is the slog logger
	Log *slog.Logger
	// ConnectPath is the HTTP/3 path dialed on the peer, which defaults to the host peer server's path
	ConnectPath string
	// PeerID returns the identity of a peer from its certificate, which defaults to the host identity
	// Runtime replicas set it to the runtime identity to reach each other's peer endpoint
	PeerID func(cert *x509.Certificate) (string, error)
	// TLSPolicy, when set, adjusts the TLS configuration for each new connection at dial time
	TLSPolicy func(*tls.Config) *tls.Config
}

// Client invokes actors on other hosts over WebTransport, pooling one session per peer address
type Client struct {
	closed      atomic.Bool
	dialed      atomic.Bool
	transport   *webtransport.Transport
	dialTimeout time.Duration
	connectPath string
	peerID      func(cert *x509.Certificate) (string, error)
	log         *slog.Logger

	sessionsMu sync.RWMutex
	sessions   map[string]*webtransport.Session
	// retired tracks sessions removed from the pool by RetireSessions until their grace period expires
	retired map[*webtransport.Session]struct{}
}

// NewClient returns a Client that dials peers using the given configuration
func NewClient(cfg ClientConfig) *Client {
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	cfg.DialTimeout = utils.PositiveOr(cfg.DialTimeout, defaultDialTimeout)
	cfg.IdleTimeout = utils.PositiveOr(cfg.IdleTimeout, defaultIdleTimeout)
	if cfg.ConnectPath == "" {
		cfg.ConnectPath = protocol.PeerConnectPath
	}
	if cfg.PeerID == nil {
		cfg.PeerID = ca.HostIDFromCert
	}

	// The dialer's QUIC idle timeout reclaims a session once it stops carrying traffic, while an active stream keeps it alive
	transport := wt.NewDialer(cfg.TLSConfig, wt.WithMaxIdleTimeout(cfg.IdleTimeout))
	if cfg.TLSPolicy != nil {
		policy := cfg.TLSPolicy
		transport.DialAddr = func(ctx context.Context, addr string, tlsConf *tls.Config, quicConf *quic.Config) (*quic.Conn, error) {
			return quic.DialAddrEarly(ctx, addr, policy(tlsConf), quicConf)
		}
	}

	return &Client{
		transport:   transport,
		dialTimeout: cfg.DialTimeout,
		connectPath: cfg.ConnectPath,
		peerID:      cfg.PeerID,
		log:         cfg.Log,
		sessions:    make(map[string]*webtransport.Session),
		retired:     make(map[*webtransport.Session]struct{}),
	}
}

// InvokeObject performs an object invocation against the actor on the peer at address
// A returned protocol error that is Retryable signals the caller to invalidate its cached placement and retry a fresh lookup
func (c *Client) InvokeObject(ctx context.Context, address string, req protocol.InvokeActorRequest) (resp protocol.InvokeActorResponse, perr *protocol.Error) {
	req.Mode = protocol.InvocationModeObject

	// Span the cross-host call as a client span, the parent of the peer's server-side execution span
	ctx, span := tracing.Start(ctx, "rpc.peer.invoke",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			tracing.PeerAddress(address),
			tracing.HostID(req.TargetHostID),
			tracing.ActorType(req.ActorType),
			tracing.ActorID(req.ActorID),
			tracing.ActorMethod(req.Method),
		),
	)
	defer func() {
		if perr != nil {
			tracing.End(span, perr)
			return
		}
		span.End()
	}()

	// Reuse a live pooled session to the peer, evicting and redialing once if a reused session carries a stale host certificate
	session, dialErr, pinErr := c.pinnedSession(ctx, address, req.TargetHostID)
	if dialErr != nil {
		// A connection that cannot be established is treated as stale placement so the caller re-resolves it
		return protocol.InvokeActorResponse{}, protocol.NewErrorf(protocol.ErrCodeRetryLater, "failed to connect to peer %s: %v", address, dialErr)
	} else if pinErr != nil {
		return protocol.InvokeActorResponse{}, pinErr
	}

	// Open a fresh stream for this invocation (which WebTransport multiplexes over the peer connection)
	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		// The session may have died, in which case the next invocation's session() will detect and replace it
		return protocol.InvokeActorResponse{}, protocol.NewErrorf(protocol.ErrCodeRetryLater, "failed to open stream to peer %s: %v", address, err)
	}
	defer wt.CloseStream(stream)

	// Build the invocation envelope carrying the encoded argument and target identity
	env, err := protocol.NewRequest(protocol.KindInvokeActor, req)
	if err != nil {
		return protocol.InvokeActorResponse{}, protocol.NewErrorf(protocol.ErrCodeInternal, "failed to encode invocation: %v", err)
	}

	// Propagate the active trace context so the peer continues the same distributed trace
	protocol.InjectTraceContext(ctx, env)

	// Set up a context watcher that unblocks the stream's blocking calls when the context is done, since QUIC streams are not context-aware
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = stream.SetDeadline(time.Now())
		case <-stop:
			// Nop
		}
	}()

	// Pre-send: a write failure means the peer never received the full request, so the caller can safely retry
	err = protocol.WriteMessage(stream, env)
	if err != nil {
		ctxErr := contextError(ctx, "before invocation reached peer "+address)
		if ctxErr != nil {
			return protocol.InvokeActorResponse{}, ctxErr
		}

		return protocol.InvokeActorResponse{}, protocol.NewErrorf(protocol.ErrCodeRetryLater, "failed to send invocation to peer %s: %v", address, err)
	}

	// Post-send: the request was delivered and the actor may have already executed
	// A read failure must not trigger an auto-retry to avoid double-execution of non-idempotent methods
	respEnv, err := protocol.ReadMessage(stream)
	if err != nil {
		ctxErr := contextError(ctx, "while waiting for response from peer "+address)
		if ctxErr != nil {
			return protocol.InvokeActorResponse{}, ctxErr
		}

		return protocol.InvokeActorResponse{}, protocol.NewErrorf(protocol.ErrCodeTransportFailure, "lost response from peer %s after the request was delivered: %v", address, err)
	}

	// Surface a structured error from the peer
	perr, isErr := respEnv.AsError()
	if isErr {
		return protocol.InvokeActorResponse{}, perr
	}

	// Decode the result of the invocation
	var out protocol.InvokeActorResponse
	err = respEnv.DecodePayload(&out)
	if err != nil {
		return protocol.InvokeActorResponse{}, protocol.NewErrorf(protocol.ErrCodeInternal, "failed to decode invocation response: %v", err)
	}

	return out, nil
}

// InvokeStream performs a stream invocation against the actor on the peer at address
// The request body is streamed from body
// On success the returned reader carries the streamed response body and must be closed by the caller
// A returned protocol error that is Retryable signals the caller to invalidate its cached placement and retry a fresh lookup
func (c *Client) InvokeStream(ctx context.Context, address string, req protocol.InvokeActorRequest, body io.Reader) (respCT string, respBody io.ReadCloser, perr *protocol.Error) {
	req.Mode = protocol.InvocationModeStream

	// Span the cross-host call as a client span, the parent of the peer's server-side execution span
	ctx, span := tracing.Start(ctx, "rpc.peer.invoke.stream",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			tracing.PeerAddress(address),
			tracing.HostID(req.TargetHostID),
			tracing.ActorType(req.ActorType),
			tracing.ActorID(req.ActorID),
			tracing.ActorMethod(req.Method),
		),
	)
	defer func() {
		if perr != nil {
			tracing.End(span, perr)
			return
		}
		span.End()
	}()

	// Reuse a live pooled session to the peer, evicting and redialing once if a reused session carries a stale host certificate
	session, dialErr, pinErr := c.pinnedSession(ctx, address, req.TargetHostID)
	if dialErr != nil {
		return "", nil, protocol.NewErrorf(protocol.ErrCodeRetryLater, "failed to connect to peer %s: %v", address, dialErr)
	} else if pinErr != nil {
		return "", nil, pinErr
	}

	// Open a fresh stream for this invocation
	// The read side stays open to carry the response body
	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		return "", nil, protocol.NewErrorf(protocol.ErrCodeRetryLater, "failed to open stream to peer %s: %v", address, err)
	}

	// Bound the whole call by the caller's context, including reading the response body after this returns
	// QUIC streams are not context-aware, so a watcher expires the stream's deadline to unblock any pending read or write
	// The body reader takes over the watcher on success and stops it when the caller closes the body, so every other return stops it here
	stopWatch := context.AfterFunc(ctx, func() {
		_ = stream.SetDeadline(time.Now())
	})
	handedOff := false
	defer func() {
		if !handedOff {
			stopWatch()
		}
	}()

	// Send the invocation metadata frame
	env, err := protocol.NewRequest(protocol.KindInvokeActor, req)
	if err != nil {
		wt.CloseStream(stream)
		return "", nil, protocol.NewErrorf(protocol.ErrCodeInternal, "failed to encode invocation: %v", err)
	}

	// Propagate the active trace context so the peer continues the same distributed trace
	protocol.InjectTraceContext(ctx, env)

	err = protocol.WriteMessage(stream, env)
	if err != nil {
		wt.CloseStream(stream)
		ctxErr := contextError(ctx, "before invocation reached peer "+address)
		if ctxErr != nil {
			return "", nil, ctxErr
		}

		return "", nil, protocol.NewErrorf(protocol.ErrCodeRetryLater, "failed to send invocation to peer %s: %v", address, err)
	}

	// Stream the request body, then close the write side to signal its end
	if body != nil {
		_, err = io.Copy(stream, body)
		if err != nil {
			// Reset the send half rather than closing it cleanly so the peer sees an aborted upload as a read error instead of EOF
			stream.CancelWrite(0)
			stream.CancelRead(0)
			ctxErr := contextError(ctx, "while streaming request body to peer "+address)
			if ctxErr != nil {
				return "", nil, ctxErr
			}

			return "", nil, protocol.NewErrorf(protocol.ErrCodeRetryLater, "failed to stream request body to peer %s: %v", address, err)
		}
	}
	_ = stream.Close()

	// Read the response metadata frame
	respEnv, err := protocol.ReadMessage(stream)
	if err != nil {
		stream.CancelRead(0)
		ctxErr := contextError(ctx, "while waiting for response from peer "+address)
		if ctxErr != nil {
			return "", nil, ctxErr
		}

		return "", nil, protocol.NewErrorf(protocol.ErrCodeRetryLater, "failed to read response from peer %s: %v", address, err)
	}

	// Surface a structured error from the peer (host mismatch, halted actor, invocation failure, and so on)
	perr, isErr := respEnv.AsError()
	if isErr {
		stream.CancelRead(0)
		return "", nil, perr
	}

	var meta protocol.InvokeActorResponse
	err = respEnv.DecodePayload(&meta)
	if err != nil {
		stream.CancelRead(0)
		return "", nil, protocol.NewErrorf(protocol.ErrCodeInternal, "failed to decode invocation response: %v", err)
	}

	// The remaining bytes on the stream are the response body, which the caller reads and then closes
	// The context watcher stays active so a stalled peer can't block the caller's reads past its context
	handedOff = true
	return meta.ContentType, &streamBody{
		stream: stream,
		ctxCause: func() error {
			return context.Cause(ctx)
		},
		stopWatch: stopWatch,
	}, nil
}

// verifyPeerHostID pins an established session to the host identity placement told us to dial
// The peer certificate was already verified against the cluster CA during the handshake, so this only asserts it is the intended host, which stops a different but cluster-valid host at the same address from receiving the invocation
// The pool is keyed by address, so this also guards against a pooled session for one host silently satisfying a call meant for another after an address is reused
// An empty expected ID skips the check, since the caller did not pin a specific host
func (c *Client) verifyPeerHostID(session *webtransport.Session, expectedHostID string) *protocol.Error {
	if expectedHostID == "" {
		return nil
	}

	// Read the peer's authenticated certificate from the completed handshake
	certs := session.SessionState().ConnectionState.TLS.PeerCertificates
	if len(certs) == 0 {
		return protocol.NewError(protocol.ErrCodeHostMismatch, "peer presented no certificate")
	}

	// A mismatch means the host at this address is not the one placement selected, so the caller should re-resolve
	gotHostID, err := c.peerID(certs[0])
	if err != nil {
		return protocol.NewErrorf(protocol.ErrCodeHostMismatch, "peer identity is invalid: %v", err)
	}
	if gotHostID != expectedHostID {
		return protocol.NewErrorf(protocol.ErrCodeHostMismatch, "peer is host %q, not the expected %q", gotHostID, expectedHostID)
	}

	return nil
}

// pinnedSession returns a live session verified against expectedHostID
// When a pooled session fails host-ID verification (for example after an IP/port is reused by a restarted host), it is evicted and closed and one fresh dial is attempted immediately
func (c *Client) pinnedSession(ctx context.Context, address string, expectedHostID string) (*webtransport.Session, error, *protocol.Error) {
	session, reused, err := c.session(ctx, address)
	if err != nil {
		return nil, err, nil
	}

	perr := c.verifyPeerHostID(session, expectedHostID)
	if perr == nil {
		return session, nil, nil
	}

	// Evict and close the mismatched session so future calls never reuse it
	c.evictSession(address, session)
	_ = session.CloseWithError(0, "peer host ID mismatch")
	if !reused {
		return nil, nil, perr
	}

	// Redial once when the mismatch came from a stale pooled session
	session, _, err = c.session(ctx, address)
	if err != nil {
		return nil, err, nil
	}

	perr = c.verifyPeerHostID(session, expectedHostID)
	if perr != nil {
		c.evictSession(address, session)
		_ = session.CloseWithError(0, "peer host ID mismatch")
		return nil, nil, perr
	}

	return session, nil, nil
}

// evictSession removes target from c.sessions only when it is still the pooled entry for address
func (c *Client) evictSession(address string, target *webtransport.Session) {
	c.sessionsMu.Lock()
	cur, ok := c.sessions[address]
	if ok && cur == target {
		delete(c.sessions, address)
	}
	c.sessionsMu.Unlock()
}

// session returns a live pooled session for the peer address, reporting whether an existing pooled session was reused
func (c *Client) session(ctx context.Context, address string) (*webtransport.Session, bool, error) {
	if c.closed.Load() {
		return nil, false, errClientClosed
	}

	// Fast path: concurrent read lock while reusing a live pooled session
	c.sessionsMu.RLock()
	existing, ok := c.sessions[address]
	c.sessionsMu.RUnlock()
	if ok && existing != nil && existing.Context().Err() == nil {
		return existing, true, nil
	}

	created, err := c.dial(ctx, address)
	if err != nil {
		return nil, false, err
	}

	c.sessionsMu.Lock()
	if c.closed.Load() {
		c.sessionsMu.Unlock()
		_ = created.CloseWithError(0, "")
		return nil, false, errClientClosed
	}

	cur, hasCur := c.sessions[address]
	if hasCur && cur != nil && cur.Context().Err() == nil {
		c.sessionsMu.Unlock()
		_ = created.CloseWithError(0, "")
		return cur, true, nil
	}

	c.sessions[address] = created
	c.sessionsMu.Unlock()
	if hasCur && cur != nil {
		_ = cur.CloseWithError(0, "")
	}

	// Automatically prune the pooled entry once the session's context closes so churned addresses never leak map entries
	context.AfterFunc(created.Context(), func() {
		c.evictSession(address, created)
	})

	return created, false, nil
}

// dial opens a new WebTransport session to the peer at address
// Mutual authentication is performed by the TLS layer: the dialer presents the host's workload certificate and verifies the peer's
func (c *Client) dial(ctx context.Context, address string) (*webtransport.Session, error) {
	dialURL, err := FormatDialURL(address, c.connectPath)
	if err != nil {
		return nil, err
	}

	dialCtx, cancel := context.WithTimeout(ctx, c.dialTimeout)
	defer cancel()

	rsp, session, err := c.transport.Dial(dialCtx, dialURL, nil)
	// The dialer lazily initializes its transport on the first Dial, so record that it is now safe to close
	c.dialed.Store(true)
	if err != nil {
		return nil, err
	}

	if rsp.StatusCode < 200 || rsp.StatusCode >= 300 {
		_ = session.CloseWithError(0, "")
		return nil, fmt.Errorf("peer returned unexpected status %d", rsp.StatusCode)
	}

	return session, nil
}

// RetireSessions removes all pooled peer sessions so subsequent calls dial fresh connections under the updated crypto policy
// Retired sessions stay open for retiredSessionGrace (or until Close) so non-idempotent in-flight calls are not aborted
func (c *Client) RetireSessions() {
	c.sessionsMu.Lock()
	toRetire := make([]*webtransport.Session, 0, len(c.sessions))
	for address, session := range c.sessions {
		delete(c.sessions, address)
		if session != nil {
			c.retired[session] = struct{}{}
			toRetire = append(toRetire, session)
		}
	}
	c.sessionsMu.Unlock()

	for _, session := range toRetire {
		time.AfterFunc(retiredSessionGrace, func() {
			c.closeRetired(session)
		})
	}
}

// closeRetired closes a retired session if Close has not already done so
func (c *Client) closeRetired(session *webtransport.Session) {
	c.sessionsMu.Lock()
	_, ok := c.retired[session]
	delete(c.retired, session)
	c.sessionsMu.Unlock()

	if ok {
		_ = session.CloseWithError(0, "crypto policy changed")
	}
}

// Close tears down all pooled sessions and the dialer
func (c *Client) Close() {
	// Flag the client closed so session() pools nothing more
	c.closed.Store(true)

	// Close the dialer so no new connection can be established
	// The dialer's transport is created lazily on the first Dial, and closing it before then panics, so only close it if we ever dialed
	if c.dialed.Load() {
		_ = c.transport.Close()
	}

	// Close the pooled sessions and the retired ones still in their grace period
	c.sessionsMu.Lock()
	toClose := make([]*webtransport.Session, 0, len(c.sessions)+len(c.retired))
	for address, session := range c.sessions {
		delete(c.sessions, address)
		if session != nil {
			toClose = append(toClose, session)
		}
	}
	for session := range c.retired {
		delete(c.retired, session)
		toClose = append(toClose, session)
	}
	c.sessionsMu.Unlock()

	for _, session := range toClose {
		_ = session.CloseWithError(0, "")
	}
}
