// Package wt centralizes the WebTransport server and client configuration shared by the runtime and hosts
package wt

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
)

// Option customizes the QUIC configuration of a WebTransport server or dialer
type Option func(*quic.Config)

// WithMaxIdleTimeout closes a QUIC connection after it has been idle for d, with no streams or packets in flight
// Peer sessions use this so a session stays open across repeated calls but is reclaimed once it goes quiet, while an in-flight stream keeps the connection alive because its packets reset the idle timer
func WithMaxIdleTimeout(d time.Duration) Option {
	return func(c *quic.Config) {
		if d > 0 {
			c.MaxIdleTimeout = d
		}
	}
}

// WithMaxIncomingStreams caps the number of concurrent bidirectional streams a peer may open on a connection
// A server uses this to bound the streams a single connection can hold open, which backs its in-flight request limit
// An accepted stream keeps counting against the limit until both of its directions are closed or canceled, as CloseStream does
func WithMaxIncomingStreams(n int64) Option {
	return func(c *quic.Config) {
		if n > 0 {
			c.MaxIncomingStreams = n
		}
	}
}

// NewServer builds a WebTransport server bound to addr that serves handler
// It advertises the HTTP/3 ALPN and the WebTransport SETTINGS so clients can negotiate sessions
func NewServer(addr string, tlsConfig *tls.Config, handler http.Handler, opts ...Option) *webtransport.Server {
	// WebTransport runs only over HTTP/3, so the server offers just the h3 ALPN
	tlsConfig.NextProtos = []string{http3.NextProtoH3}

	srv := &webtransport.Server{
		H3: &http3.Server{
			Addr:       addr,
			TLSConfig:  tlsConfig,
			QUICConfig: quicConfig(opts...),
			Handler:    handler,
		},
	}

	// Enable the WebTransport SETTINGS and make the QUIC connection available to Upgrade
	webtransport.ConfigureHTTP3Server(srv.H3)
	return srv
}

// startupPacketConn signals when webtransport.Server.Serve has reached the packet connection after registering its internal wait group
type startupPacketConn struct {
	*net.UDPConn

	ready chan struct{}
	once  sync.Once
}

// SyscallConn is the first packet connection method quic-go calls while initializing its transport
func (c *startupPacketConn) SyscallConn() (syscall.RawConn, error) {
	c.once.Do(func() {
		close(c.ready)
	})
	return c.UDPConn.SyscallConn()
}

// ServeWithContext serves WebTransport until the context is canceled and closes active sessions before returning
// Waiting until Serve touches the packet connection ensures Close cannot race its internal wait-group registration
func ServeWithContext(ctx context.Context, srv *webtransport.Server, conn *net.UDPConn) (serveErr error, closeErr error) {
	readyConn := &startupPacketConn{
		UDPConn: conn,
		ready:   make(chan struct{}),
	}
	serveDone := false

	// Start Serve with a buffered result so shutdown can wait inside Close without blocking its return
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve(readyConn)
	}()

	// Wait until Serve has registered its internal reference or has failed before touching Close
	select {
	case serveErr = <-serveErrCh:
		serveDone = true
	case <-readyConn.ready:
		// Keep serving until the listener fails or the caller requests shutdown
		select {
		case serveErr = <-serveErrCh:
			serveDone = true
		case <-ctx.Done():
		}
	}

	// Close while the UDP socket is still open so peers receive QUIC connection-close frames
	closeErr = srv.Close()

	// Close waits for Serve to finish after cancellation, but a listener error may already have supplied the result
	if !serveDone {
		serveErr = <-serveErrCh
	}

	return serveErr, closeErr
}

// NewDialer builds a WebTransport client dialer with the required QUIC settings
// The provided tlsConfig must already advertise the HTTP/3 ALPN
func NewDialer(tlsConfig *tls.Config, opts ...Option) *webtransport.Transport {
	return &webtransport.Transport{
		TLSClientConfig: tlsConfig,
		QUICConfig:      quicConfig(opts...),
	}
}

// CloseStream closes both directions of a WebTransport stream so the session can release its stream credit
func CloseStream(stream *webtransport.Stream) {
	_ = stream.Close()
	stream.CancelRead(0)
}

// IsServeError returns true if an error returned by a webtransport.Server serve method is an error to report, usually during initialization
// It ignores the ErrServerClosed errors
func IsServeError(err error) bool {
	return err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, quic.ErrServerClosed)
}

// quicConfig returns the QUIC configuration required for WebTransport, with any options applied
// Datagram support and stream-reset partial delivery are mandatory for the WebTransport handshake
// Stream credit release lets webtransport-go return a stream's credit to the peer only once it is done with the stream: it turns it on for the QUIC connections it creates, and refuses ones created without it
func quicConfig(opts ...Option) *quic.Config {
	c := &quic.Config{
		EnableDatagrams:                  true,
		EnableStreamResetPartialDelivery: true,
		RequireStreamCreditRelease:       true,
	}

	for _, o := range opts {
		o(c)
	}

	return c
}
