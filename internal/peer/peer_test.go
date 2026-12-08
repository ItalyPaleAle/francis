package peer

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/italypaleale/francis/internal/featurelevel"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/actor"
	"github.com/italypaleale/francis/internal/hosttls"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
	"github.com/italypaleale/francis/protocol"
)

// peerTestPSK is the fixed runtime PSK the peer tests derive their cluster CA from
var peerTestPSK = []byte("peer-test-psk-0123456789abcdefgh")

// peerTLSPair builds matching server and client TLS configs for host-to-host mTLS, both signed by the same test CA
func peerTLSPair(t *testing.T) (server *tls.Config, client *tls.Config) {
	t.Helper()
	cas, err := ca.MLDSA87Bundle([][]byte{peerTestPSK})
	require.NoError(t, err)
	pool := ca.NewCertPool(cas)

	server = hosttls.PeerServerTLSConfig(newHostHolder(t, cas[0], pool, "host-b"), featurelevel.NewFloor())
	client = hosttls.PeerClientTLSConfig(newHostHolder(t, cas[0], pool, "host-a"), featurelevel.NewFloor())
	return server, client
}

// newHostHolder issues a workload certificate for hostID and returns a holder seeded with it and the trust pool
func newHostHolder(t *testing.T, signer *ca.CA, pool *x509.CertPool, hostID string) *certholder.Holder {
	t.Helper()

	priv, err := ca.GenerateKey(signer.Algorithm())
	require.NoError(t, err)

	der, err := signer.IssueWorkloadCert(ca.HostURI(hostID), priv.Public(), time.Hour)
	require.NoError(t, err)

	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	return certholder.New(&tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}, pool)
}

// freeUDPAddr returns a localhost address with a currently-free UDP port
func freeUDPAddr(t *testing.T) string {
	t.Helper()

	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := pc.LocalAddr().String()
	err = pc.Close()
	require.NoError(t, err)

	return addr
}

func TestPeerServerImmediateShutdown(t *testing.T) {
	serverTLS, _ := peerTLSPair(t)

	// Repeat the canceled startup path so the race detector exercises shutdown at every point in server initialization
	for range 100 {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		ps := NewServer(ServerConfig{
			Bind:      "127.0.0.1:0",
			TLSConfig: serverTLS,
			Log:       slog.New(slog.DiscardHandler),
		})
		err := ps.Run(ctx)
		require.NoError(t, err)
	}
}

// echoHandler returns the request argument as the result, or a structured error for the "boom" method
func echoHandler(_ context.Context, req protocol.InvokeActorRequest) (protocol.InvokeActorResponse, *protocol.Error) {
	if req.Method == "boom" {
		return protocol.InvokeActorResponse{}, protocol.NewError(protocol.ErrCodeInvokeFailed, "actor failed")
	}

	return protocol.InvokeActorResponse{Data: req.Data}, nil
}

func TestPeerServerHandleObject(t *testing.T) {
	newReq := func(t *testing.T, payload protocol.InvokeActorRequest) *protocol.Envelope {
		t.Helper()

		env, err := protocol.NewRequest(protocol.KindInvokeActor, payload)
		require.NoError(t, err)

		return env
	}

	t.Run("object invocation returns the result", func(t *testing.T) {
		ps := NewServer(ServerConfig{
			HostID:  func() string { return "host-b" },
			Handler: echoHandler,
		})

		env := newReq(t, protocol.InvokeActorRequest{
			ActorType: "T",
			ActorID:   "a1",
			Method:    "echo",
			Mode:      protocol.InvocationModeObject,
			Data:      []byte("arg"),
		})

		resp := ps.handleObject(t.Context(), env, protocol.InvokeActorRequest{
			Method: "echo",
			Data:   []byte("arg"),
		})
		require.Equal(t, protocol.KindInvokeActorResponse, resp.Kind)

		var out protocol.InvokeActorResponse
		err := resp.DecodePayload(&out)
		require.NoError(t, err)
		assert.Equal(t, []byte("arg"), out.Data)
	})

	t.Run("handler error is relayed", func(t *testing.T) {
		ps := NewServer(ServerConfig{
			HostID:  func() string { return "host-b" },
			Handler: echoHandler,
		})

		env := protocol.NewEnvelope(protocol.KindInvokeActor, nil)
		resp := ps.handleObject(t.Context(), env, protocol.InvokeActorRequest{Method: "boom"})
		perr, ok := resp.AsError()
		require.True(t, ok)
		assert.Equal(t, protocol.ErrCodeInvokeFailed, perr.Code)
	})

	t.Run("object invocation is unsupported when no handler is registered", func(t *testing.T) {
		ps := NewServer(ServerConfig{
			HostID: func() string { return "host-b" },
		})

		env := protocol.NewEnvelope(protocol.KindInvokeActor, nil)
		resp := ps.handleObject(t.Context(), env, protocol.InvokeActorRequest{})
		perr, ok := resp.AsError()
		require.True(t, ok)
		assert.Equal(t, protocol.ErrCodeInvokeModeUnsupported, perr.Code)
	})
}

func TestPeerInvocationIntegration(t *testing.T) {
	addr := freeUDPAddr(t)

	srvTLS, cliTLS := peerTLSPair(t)

	ps := NewServer(ServerConfig{
		Bind:      addr,
		TLSConfig: srvTLS,
		HostID:    func() string { return "host-b" },
		Handler:   echoHandler,
		Log:       slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	arg, err := protocol.Marshal("hello peer")
	require.NoError(t, err)

	// Retry the first invocation until the server is accepting connections
	var (
		out  protocol.InvokeActorResponse
		perr *protocol.Error
	)
	deadline := time.Now().Add(10 * time.Second)
	for {
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		out, perr = pc.InvokeObject(reqCtx, addr, protocol.InvokeActorRequest{
			TargetHostID: "host-b",
			ActorType:    "T",
			ActorID:      "a1",
			Method:       "echo",
			Data:         arg,
		})
		reqCancel()
		if perr == nil || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Nil(t, perr, "invocation should succeed once the peer server is up")

	var got string
	err = protocol.Unmarshal(out.Data, &got)
	require.NoError(t, err)
	assert.Equal(t, "hello peer", got)

	// Exceed the server's initial QUIC stream allowance to prove completed invocations return their stream credit
	for range defaultMaxInFlightRequests + inFlightStreamBuffer + 10 {
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		_, perr = pc.InvokeObject(reqCtx, addr, protocol.InvokeActorRequest{
			TargetHostID: "host-b",
			ActorType:    "T",
			ActorID:      "a1",
			Method:       "echo",
			Data:         arg,
		})
		reqCancel()
		require.Nil(t, perr)
	}

	// An invocation aimed at a stale placement is rejected with a retryable host mismatch
	reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
	_, perr = pc.InvokeObject(reqCtx, addr, protocol.InvokeActorRequest{
		TargetHostID: "stale-host",
		ActorType:    "T",
		ActorID:      "a1",
		Method:       "echo",
		Data:         arg,
	})
	reqCancel()
	require.NotNil(t, perr)
	assert.Equal(t, protocol.ErrCodeHostMismatch, perr.Code)
	assert.True(t, perr.Retryable())
}

func TestPeerInvocationRejectedWhenDraining(t *testing.T) {
	addr := freeUDPAddr(t)

	srvTLS, cliTLS := peerTLSPair(t)

	// The server flips into draining mid-test so we can prove both that it serves normally and that it then rejects new invocations
	var draining atomic.Bool
	ps := NewServer(ServerConfig{
		Bind:          addr,
		TLSConfig:     srvTLS,
		HostID:        func() string { return "host-b" },
		Handler:       echoHandler,
		StreamHandler: echoStreamHandler,
		Draining:      draining.Load,
		Log:           slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	req := protocol.InvokeActorRequest{
		TargetHostID: "host-b",
		ActorType:    "T",
		ActorID:      "a1",
		Method:       "echo",
		Data:         []byte("arg"),
	}

	// Retry the first invocation until the server is accepting connections, while it is not yet draining
	var perr *protocol.Error
	deadline := time.Now().Add(10 * time.Second)
	for {
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		_, perr = pc.InvokeObject(reqCtx, addr, req)
		reqCancel()
		if perr == nil || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Nil(t, perr, "invocation should succeed before the host starts draining")

	// Once draining, a new object invocation is rejected with a retryable draining error before reaching the handler
	draining.Store(true)
	reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
	_, perr = pc.InvokeObject(reqCtx, addr, req)
	reqCancel()
	require.NotNil(t, perr, "a draining host must reject the object invocation")
	assert.Equal(t, protocol.ErrCodeHostDraining, perr.Code)
	assert.True(t, perr.Retryable())

	// A stream invocation is rejected the same way
	streamReq := req
	streamReq.Mode = protocol.InvocationModeStream
	reqCtx, reqCancel = context.WithTimeout(ctx, 2*time.Second)
	_, _, perr = pc.InvokeStream(reqCtx, addr, streamReq, bytes.NewReader([]byte("body")))
	reqCancel()
	require.NotNil(t, perr, "a draining host must reject the stream invocation")
	assert.Equal(t, protocol.ErrCodeHostDraining, perr.Code)
	assert.True(t, perr.Retryable())
}

func TestPeerInFlightInvocationCompletesDuringDrain(t *testing.T) {
	addr := freeUDPAddr(t)

	srvTLS, cliTLS := peerTLSPair(t)

	// The "block" method holds the handler open until released, so a test can flip draining while the invocation is in flight
	var draining atomic.Bool
	started := make(chan struct{})
	release := make(chan struct{})
	handler := func(_ context.Context, req protocol.InvokeActorRequest) (protocol.InvokeActorResponse, *protocol.Error) {
		if req.Method == "block" {
			close(started)
			<-release
		}
		return protocol.InvokeActorResponse{Data: req.Data}, nil
	}

	ps := NewServer(ServerConfig{
		Bind:      addr,
		TLSConfig: srvTLS,
		HostID:    func() string { return "host-b" },
		Handler:   handler,
		Draining:  draining.Load,
		Log:       slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	baseReq := protocol.InvokeActorRequest{
		TargetHostID: "host-b",
		ActorType:    "T",
		ActorID:      "a1",
		Mode:         protocol.InvocationModeObject,
	}

	// Warm up with a quick echo, retrying until the server is accepting connections, while it is not yet draining
	var perr *protocol.Error
	deadline := time.Now().Add(10 * time.Second)
	for {
		warmReq := baseReq
		warmReq.Method = "echo"
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		_, perr = pc.InvokeObject(reqCtx, addr, warmReq)
		reqCancel()
		if perr == nil || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Nil(t, perr, "warmup invocation should succeed before draining")

	// Start an invocation that blocks in the handler
	// It passes the draining gate while draining is still false
	type result struct {
		resp protocol.InvokeActorResponse
		perr *protocol.Error
	}
	inflight := make(chan result, 1)
	go func() {
		req := baseReq
		req.Method = "block"
		req.Data = []byte("payload")
		resp, perr := pc.InvokeObject(ctx, addr, req)
		inflight <- result{resp: resp, perr: perr}
	}()

	// Wait until the in-flight handler is running, then flip into draining
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight invocation did not start")
	}
	draining.Store(true)

	// A new invocation arriving during the drain is rejected
	reqCtx, reqCancel := context.WithTimeout(ctx, 5*time.Second)
	newReq := baseReq
	newReq.Method = "echo"
	_, perr = pc.InvokeObject(reqCtx, addr, newReq)
	reqCancel()
	require.NotNil(t, perr, "a new invocation must be rejected while draining")
	assert.Equal(t, protocol.ErrCodeHostDraining, perr.Code)

	// The in-flight invocation must still complete normally once released, despite draining
	close(release)
	select {
	case res := <-inflight:
		require.Nil(t, res.perr, "an in-flight invocation must finish normally during the drain window")
		assert.Equal(t, []byte("payload"), res.resp.Data)
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight invocation did not complete")
	}
}

func TestPeerInvocationRejectedWhenOverloaded(t *testing.T) {
	addr := freeUDPAddr(t)

	srvTLS, cliTLS := peerTLSPair(t)

	// The "block" method holds its in-flight slot until released, so the test can saturate the single-slot session
	started := make(chan struct{})
	release := make(chan struct{})
	handler := func(_ context.Context, req protocol.InvokeActorRequest) (protocol.InvokeActorResponse, *protocol.Error) {
		if req.Method == "block" {
			close(started)
			<-release
		}
		return protocol.InvokeActorResponse{Data: req.Data}, nil
	}

	// A single in-flight slot makes the limit trivial to saturate
	ps := NewServer(ServerConfig{
		Bind:                addr,
		TLSConfig:           srvTLS,
		HostID:              func() string { return "host-b" },
		Handler:             handler,
		MaxInFlightRequests: 1,
		Log:                 slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	baseReq := protocol.InvokeActorRequest{
		TargetHostID: "host-b",
		ActorType:    "T",
		ActorID:      "a1",
		Mode:         protocol.InvocationModeObject,
	}

	// Warm up with a quick echo, retrying until the server is accepting connections
	var perr *protocol.Error
	deadline := time.Now().Add(10 * time.Second)
	for {
		warmReq := baseReq
		warmReq.Method = "echo"
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		_, perr = pc.InvokeObject(reqCtx, addr, warmReq)
		reqCancel()
		if perr == nil || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Nil(t, perr, "warmup invocation should succeed")

	// Start an invocation that blocks in the handler, occupying the session's only in-flight slot
	type result struct {
		resp protocol.InvokeActorResponse
		perr *protocol.Error
	}
	inflight := make(chan result, 1)
	go func() {
		req := baseReq
		req.Method = "block"
		req.Data = []byte("payload")
		resp, bperr := pc.InvokeObject(ctx, addr, req)
		inflight <- result{resp: resp, perr: bperr}
	}()

	// Wait until the in-flight handler has claimed the slot
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight invocation did not start")
	}

	// A second invocation cannot claim a slot, so it is rejected in-band with a retryable overloaded error
	// That it gets a structured reply at all proves the QUIC stream buffer admits the excess stream rather than stalling it
	reqCtx, reqCancel := context.WithTimeout(ctx, 5*time.Second)
	overReq := baseReq
	overReq.Method = "echo"
	_, perr = pc.InvokeObject(reqCtx, addr, overReq)
	reqCancel()
	require.NotNil(t, perr, "an invocation past the in-flight limit must be rejected")
	assert.Equal(t, protocol.ErrCodeOverloaded, perr.Code)
	assert.True(t, perr.Retryable(), "an overloaded rejection must be retryable")

	// Releasing the in-flight handler frees the slot and completes the blocked invocation
	close(release)
	select {
	case res := <-inflight:
		require.Nil(t, res.perr, "the in-flight invocation should complete normally")
		assert.Equal(t, []byte("payload"), res.resp.Data)
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight invocation did not complete")
	}

	// With the slot freed, a fresh invocation succeeds again
	reqCtx, reqCancel = context.WithTimeout(ctx, 5*time.Second)
	freeReq := baseReq
	freeReq.Method = "echo"
	freeReq.Data = []byte("after")
	resp, perr := pc.InvokeObject(reqCtx, addr, freeReq)
	reqCancel()
	require.Nil(t, perr, "an invocation after the slot is freed should succeed")
	assert.Equal(t, []byte("after"), resp.Data)
}

// startTestPeerServer starts a peer server and matching client wired with mTLS for host-b, stopping both when the test finishes
func startTestPeerServer(t *testing.T, cfg ServerConfig) (addr string, pc *Client) {
	t.Helper()

	addr = freeUDPAddr(t)
	srvTLS, cliTLS := peerTLSPair(t)

	cfg.Bind = addr
	cfg.TLSConfig = srvTLS
	if cfg.HostID == nil {
		cfg.HostID = func() string { return "host-b" }
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	ps := NewServer(cfg)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go func() {
		_ = ps.Run(ctx)
	}()

	pc = NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	t.Cleanup(pc.Close)

	return addr, pc
}

// abandonProbe records when a blocking test handler starts and what error ended it
type abandonProbe struct {
	started chan struct{}
	done    chan error
}

func newAbandonProbe() *abandonProbe {
	return &abandonProbe{
		started: make(chan struct{}),
		done:    make(chan error, 1),
	}
}

// blockingReader yields initial on the first Read and then blocks until done is closed, simulating an upload aborted mid-body
type blockingReader struct {
	initial []byte
	sent    bool
	done    <-chan struct{}
}

func (r *blockingReader) Read(p []byte) (int, error) {
	if !r.sent {
		r.sent = true
		n := copy(p, r.initial)
		return n, nil
	}

	<-r.done
	return 0, context.Canceled
}

func TestPeerInvocationCanceledWhenCallerAbandons(t *testing.T) {
	var activeProbe atomic.Pointer[abandonProbe]

	// The "block" method parks until its context is canceled, like a wait on an event that never comes
	handler := func(ctx context.Context, req protocol.InvokeActorRequest) (protocol.InvokeActorResponse, *protocol.Error) {
		if req.Method == "block" {
			p := activeProbe.Load()
			close(p.started)
			<-ctx.Done()
			p.done <- ctx.Err()
			return protocol.InvokeActorResponse{}, protocol.NewError(protocol.ErrCodeCanceled, "canceled")
		}
		return protocol.InvokeActorResponse{Data: req.Data}, nil
	}

	streamHandler := func(ctx context.Context, req protocol.InvokeActorRequest, body io.Reader, w actor.StreamResponseWriter) *protocol.Error {
		switch req.Method {
		case "block-before-headers":
			_, err := io.ReadAll(body)
			if err != nil {
				return protocol.NewErrorf(protocol.ErrCodeInvokeFailed, "failed to read body: %v", err)
			}
			p := activeProbe.Load()
			close(p.started)
			<-ctx.Done()
			p.done <- ctx.Err()
			return protocol.NewError(protocol.ErrCodeCanceled, "canceled")
		case "block-after-chunk":
			_, err := io.ReadAll(body)
			if err != nil {
				return protocol.NewErrorf(protocol.ErrCodeInvokeFailed, "failed to read body: %v", err)
			}
			w.SetContentType("application/test")
			_, err = w.Write([]byte("chunk"))
			if err != nil {
				return protocol.NewErrorf(protocol.ErrCodeInvokeFailed, "failed to write chunk: %v", err)
			}
			p := activeProbe.Load()
			close(p.started)
			<-ctx.Done()
			p.done <- ctx.Err()
			return protocol.NewError(protocol.ErrCodeCanceled, "canceled")
		case "read-upload":
			p := activeProbe.Load()
			close(p.started)
			_, err := io.ReadAll(body)
			p.done <- err
			if err != nil {
				return protocol.NewErrorf(protocol.ErrCodeInvokeFailed, "failed to read body: %v", err)
			}
			return nil
		default:
			return echoStreamHandler(ctx, req, body, w)
		}
	}

	// A single in-flight slot makes any leaked slot across the subtests visible as an overloaded rejection
	addr, pc := startTestPeerServer(t, ServerConfig{
		Handler:             handler,
		StreamHandler:       streamHandler,
		MaxInFlightRequests: 1,
	})

	baseReq := protocol.InvokeActorRequest{
		TargetHostID: "host-b",
		ActorType:    "T",
		ActorID:      "a1",
		Mode:         protocol.InvocationModeObject,
	}

	// Warm up with a quick echo, retrying until the server is accepting connections
	var perr *protocol.Error
	deadline := time.Now().Add(10 * time.Second)
	for {
		warmReq := baseReq
		warmReq.Method = "echo"
		reqCtx, reqCancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, perr = pc.InvokeObject(reqCtx, addr, warmReq)
		reqCancel()
		if perr == nil || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Nil(t, perr, "warmup invocation should succeed")

	// assertSlotFreed verifies that the session's sole in-flight slot is returned after an abandoned call
	// The slot is released right after the handler returns, so retry briefly to avoid racing it
	assertSlotFreed := func(t *testing.T) {
		t.Helper()

		var resp protocol.InvokeActorResponse
		require.Eventually(t, func() bool {
			freeReq := baseReq
			freeReq.Method = "echo"
			freeReq.Data = []byte("after")
			reqCtx, reqCancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer reqCancel()
			var echoErr *protocol.Error
			resp, echoErr = pc.InvokeObject(reqCtx, addr, freeReq)
			return echoErr == nil
		}, 5*time.Second, 50*time.Millisecond, "an invocation after the abandoned one should succeed")
		assert.Equal(t, []byte("after"), resp.Data)
	}

	t.Run("object invocation canceled", func(t *testing.T) {
		probe := newAbandonProbe()
		activeProbe.Store(probe)

		blockCtx, blockCancel := context.WithCancel(t.Context())
		abandoned := make(chan *protocol.Error, 1)
		go func() {
			req := baseReq
			req.Method = "block"
			_, bperr := pc.InvokeObject(blockCtx, addr, req)
			abandoned <- bperr
		}()

		select {
		case <-probe.started:
		case <-time.After(10 * time.Second):
			t.Fatal("blocking invocation did not start")
		}
		blockCancel()

		select {
		case bperr := <-abandoned:
			require.NotNil(t, bperr, "the abandoned invocation should fail on the caller side")
			assert.Equal(t, protocol.ErrCodeCanceled, bperr.Code)
			assert.False(t, bperr.Retryable())
		case <-time.After(10 * time.Second):
			t.Fatal("abandoned invocation did not return to the caller")
		}

		// The handler on the server must observe the cancellation, otherwise it keeps holding the slot
		select {
		case herr := <-probe.done:
			require.ErrorIs(t, herr, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("handler of the abandoned invocation was not canceled")
		}

		assertSlotFreed(t)
	})

	t.Run("object invocation deadline exceeded", func(t *testing.T) {
		probe := newAbandonProbe()
		activeProbe.Store(probe)

		// Start with a generous context and let a short deadline expire once the handler has parked
		req := baseReq
		req.Method = "block"
		reqCtx, reqCancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer reqCancel()

		_, bperr := pc.InvokeObject(reqCtx, addr, req)
		require.NotNil(t, bperr, "the timed-out invocation should fail on the caller side")
		assert.Equal(t, protocol.ErrCodeDeadlineExceeded, bperr.Code)
		assert.False(t, bperr.Retryable())

		select {
		case herr := <-probe.done:
			require.ErrorIs(t, herr, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("handler of the timed-out invocation was not canceled")
		}

		assertSlotFreed(t)
	})

	t.Run("stream invocation canceled before response headers", func(t *testing.T) {
		probe := newAbandonProbe()
		activeProbe.Store(probe)

		blockCtx, blockCancel := context.WithCancel(t.Context())
		abandoned := make(chan *protocol.Error, 1)
		go func() {
			req := baseReq
			req.Method = "block-before-headers"
			_, _, sperr := pc.InvokeStream(blockCtx, addr, req, bytes.NewReader([]byte("req")))
			abandoned <- sperr
		}()

		select {
		case <-probe.started:
		case <-time.After(10 * time.Second):
			t.Fatal("blocking stream invocation did not start")
		}
		blockCancel()

		select {
		case sperr := <-abandoned:
			require.NotNil(t, sperr)
			assert.Equal(t, protocol.ErrCodeCanceled, sperr.Code)
			assert.False(t, sperr.Retryable(), "caller cancellation must not be marked retryable")
		case <-time.After(10 * time.Second):
			t.Fatal("abandoned stream invocation did not return to the caller")
		}

		select {
		case herr := <-probe.done:
			require.ErrorIs(t, herr, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("stream handler was not canceled")
		}

		assertSlotFreed(t)
	})

	t.Run("stream invocation deadline exceeded before response headers", func(t *testing.T) {
		probe := newAbandonProbe()
		activeProbe.Store(probe)

		req := baseReq
		req.Method = "block-before-headers"
		reqCtx, reqCancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer reqCancel()

		_, _, sperr := pc.InvokeStream(reqCtx, addr, req, bytes.NewReader([]byte("req")))
		require.NotNil(t, sperr)
		assert.Equal(t, protocol.ErrCodeDeadlineExceeded, sperr.Code)
		assert.False(t, sperr.Retryable(), "caller deadline expiration must not be marked retryable")

		select {
		case herr := <-probe.done:
			require.ErrorIs(t, herr, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("stream handler of the timed-out invocation was not canceled")
		}

		assertSlotFreed(t)
	})

	t.Run("stream invocation abandoned mid-response by closing body", func(t *testing.T) {
		probe := newAbandonProbe()
		activeProbe.Store(probe)

		req := baseReq
		req.Method = "block-after-chunk"
		reqCtx, reqCancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer reqCancel()

		ct, respBody, sperr := pc.InvokeStream(reqCtx, addr, req, bytes.NewReader([]byte("req")))
		require.Nil(t, sperr)
		require.NotNil(t, respBody)
		assert.Equal(t, "application/test", ct)

		// Read the initial chunk, wait until the server handler has parked, then abandon the response stream early
		buf := make([]byte, 5)
		_, err := io.ReadFull(respBody, buf)
		require.NoError(t, err)
		assert.Equal(t, []byte("chunk"), buf)

		select {
		case <-probe.started:
		case <-time.After(10 * time.Second):
			t.Fatal("stream handler did not park after writing initial chunk")
		}

		err = respBody.Close()
		require.NoError(t, err)

		select {
		case herr := <-probe.done:
			require.ErrorIs(t, herr, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("stream handler was not canceled when caller closed response body")
		}

		assertSlotFreed(t)
	})

	t.Run("stream invocation canceled mid-response unblocks the body read", func(t *testing.T) {
		probe := newAbandonProbe()
		activeProbe.Store(probe)

		req := baseReq
		req.Method = "block-after-chunk"
		reqCtx, reqCancel := context.WithCancel(t.Context())
		defer reqCancel()

		_, respBody, sperr := pc.InvokeStream(reqCtx, addr, req, bytes.NewReader([]byte("req")))
		require.Nil(t, sperr)
		require.NotNil(t, respBody)

		buf := make([]byte, 5)
		_, err := io.ReadFull(respBody, buf)
		require.NoError(t, err)

		select {
		case <-probe.started:
		case <-time.After(10 * time.Second):
			t.Fatal("stream handler did not park after writing initial chunk")
		}

		// The peer stalls without sending more, so a read only returns because the caller's context ends
		readErr := make(chan error, 1)
		go func() {
			_, rErr := respBody.Read(buf)
			readErr <- rErr
		}()
		reqCancel()

		select {
		case rErr := <-readErr:
			require.ErrorIs(t, rErr, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("body read was not unblocked by the canceled context")
		}

		err = respBody.Close()
		require.NoError(t, err)

		select {
		case herr := <-probe.done:
			require.ErrorIs(t, herr, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("stream handler was not canceled when caller closed response body")
		}

		assertSlotFreed(t)
	})

	t.Run("stream invocation canceled mid-upload resets request body", func(t *testing.T) {
		probe := newAbandonProbe()
		activeProbe.Store(probe)

		uploadCtx, uploadCancel := context.WithCancel(t.Context())
		abandoned := make(chan *protocol.Error, 1)
		go func() {
			req := baseReq
			req.Method = "read-upload"
			body := &blockingReader{initial: []byte("partial"), done: uploadCtx.Done()}
			_, _, sperr := pc.InvokeStream(uploadCtx, addr, req, body)
			abandoned <- sperr
		}()

		select {
		case <-probe.started:
		case <-time.After(10 * time.Second):
			t.Fatal("upload stream handler did not start")
		}
		uploadCancel()

		select {
		case sperr := <-abandoned:
			require.NotNil(t, sperr)
			assert.Equal(t, protocol.ErrCodeCanceled, sperr.Code)
		case <-time.After(10 * time.Second):
			t.Fatal("aborted upload did not return to the caller")
		}

		// The server must observe a read error on the truncated upload rather than a clean EOF
		select {
		case readErr := <-probe.done:
			require.Error(t, readErr, "an aborted upload must reset the stream rather than sending a clean EOF")
		case <-time.After(10 * time.Second):
			t.Fatal("upload stream handler did not finish reading")
		}

		assertSlotFreed(t)
	})
}

func TestPeerInvocationPinsHostIdentity(t *testing.T) {
	addr := freeUDPAddr(t)

	// The peer's certificate identity is host-b, but it claims host-z at the application layer
	// so the server's own TargetHostID check would accept host-z and only the client-side certificate pin can catch the mismatch
	cas, err := ca.MLDSA87Bundle([][]byte{peerTestPSK})
	require.NoError(t, err)
	pool := ca.NewCertPool(cas)
	srvTLS := hosttls.PeerServerTLSConfig(newHostHolder(t, cas[0], pool, "host-b"), featurelevel.NewFloor())
	cliTLS := hosttls.PeerClientTLSConfig(newHostHolder(t, cas[0], pool, "host-a"), featurelevel.NewFloor())

	// The handler records whether any invocation payload ever reached the host
	var invoked atomic.Bool
	handler := func(_ context.Context, req protocol.InvokeActorRequest) (protocol.InvokeActorResponse, *protocol.Error) {
		invoked.Store(true)
		return protocol.InvokeActorResponse{Data: req.Data}, nil
	}

	ps := NewServer(ServerConfig{
		Bind:      addr,
		TLSConfig: srvTLS,
		HostID:    func() string { return "host-z" },
		Handler:   handler,
		Log:       slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	// The client expects host-z at this address, but the peer authenticates as host-b
	req := protocol.InvokeActorRequest{
		TargetHostID: "host-z",
		ActorType:    "T",
		ActorID:      "a1",
		Method:       "echo",
		Mode:         protocol.InvocationModeObject,
		Data:         []byte("secret"),
	}

	// Retry until the server is accepting connections, once it is up the identity pin fires
	var perr *protocol.Error
	deadline := time.Now().Add(10 * time.Second)
	for {
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		_, perr = pc.InvokeObject(reqCtx, addr, req)
		reqCancel()
		// A connect failure is retryable while the server starts
		// A host-mismatch means we connected and the pin rejected before sending
		if perr != nil && perr.Code == protocol.ErrCodeHostMismatch {
			break
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	require.NotNil(t, perr, "an invocation to a peer whose identity does not match must be rejected")
	assert.Equal(t, protocol.ErrCodeHostMismatch, perr.Code)
	assert.True(t, perr.Retryable(), "a host-mismatch rejection must be retryable so the caller re-resolves")
	assert.False(t, invoked.Load(), "the payload must not reach the wrong host: the client pins the identity before sending")
}

// echoStreamHandler reads the entire request body and writes it back as the response body
func echoStreamHandler(_ context.Context, _ protocol.InvokeActorRequest, body io.Reader, w actor.StreamResponseWriter) *protocol.Error {
	data, err := io.ReadAll(body)
	if err != nil {
		return protocol.NewErrorf(protocol.ErrCodeInvokeFailed, "failed to read body: %v", err)
	}

	w.SetContentType("application/test")
	_, err = w.Write(data)
	if err != nil {
		return protocol.NewErrorf(protocol.ErrCodeInvokeFailed, "failed to write response: %v", err)
	}

	return nil
}

func TestPeerStreamInvocationIntegration(t *testing.T) {
	addr := freeUDPAddr(t)

	srvTLS, cliTLS := peerTLSPair(t)

	ps := NewServer(ServerConfig{
		Bind:          addr,
		TLSConfig:     srvTLS,
		HostID:        func() string { return "host-b" },
		StreamHandler: echoStreamHandler,
		Log:           slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	payload := []byte("a streamed request body that travels as raw bytes")

	// Retry the first invocation until the server is accepting connections
	var (
		contentType string
		respBody    io.ReadCloser
		perr        *protocol.Error
	)
	deadline := time.Now().Add(10 * time.Second)
	for {
		req := protocol.InvokeActorRequest{
			TargetHostID: "host-b",
			ActorType:    "T",
			ActorID:      "a1",
			Method:       "stream",
			ContentType:  "application/test",
		}
		// The context of the successful attempt stays alive while the body is read, since it bounds the read too
		reqCtx, reqCancel := context.WithTimeout(ctx, 10*time.Second)
		contentType, respBody, perr = pc.InvokeStream(reqCtx, addr, req, bytes.NewReader(payload))
		if perr == nil {
			defer reqCancel()
			break
		}
		reqCancel()
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Nil(t, perr, "stream invocation should succeed once the peer server is up")
	require.NotNil(t, respBody)
	defer respBody.Close()

	assert.Equal(t, "application/test", contentType)
	got, err := io.ReadAll(respBody)
	require.NoError(t, err)
	assert.Equal(t, payload, got)
}

func TestPeerStreamInvocationBodyTooLarge(t *testing.T) {
	addr := freeUDPAddr(t)

	srvTLS, cliTLS := peerTLSPair(t)

	// A tiny body cap makes the limit easy to exceed
	ps := NewServer(ServerConfig{
		Bind:               addr,
		TLSConfig:          srvTLS,
		HostID:             func() string { return "host-b" },
		StreamHandler:      echoStreamHandler,
		MaxRequestBodySize: 8,
		Log:                slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	baseReq := protocol.InvokeActorRequest{
		TargetHostID: "host-b",
		ActorType:    "T",
		ActorID:      "a1",
		Method:       "stream",
		ContentType:  "application/test",
	}

	// Warm up with a body within the cap, retrying until the server is accepting connections
	var (
		respBody io.ReadCloser
		perr     *protocol.Error
	)
	deadline := time.Now().Add(10 * time.Second)
	for {
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		_, respBody, perr = pc.InvokeStream(reqCtx, addr, baseReq, bytes.NewReader([]byte("ok")))
		reqCancel()
		if perr == nil || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Nil(t, perr, "a body within the cap should succeed")
	require.NotNil(t, respBody)

	err := respBody.Close()
	require.NoError(t, err)

	// A body exceeding the cap fails the invocation rather than being read unbounded
	reqCtx, reqCancel := context.WithTimeout(ctx, 5*time.Second)
	_, _, perr = pc.InvokeStream(reqCtx, addr, baseReq, bytes.NewReader([]byte("this body is well beyond eight bytes")))
	reqCancel()
	require.NotNil(t, perr, "a body exceeding the cap must fail the invocation")
	assert.Equal(t, protocol.ErrCodeInvokeFailed, perr.Code)
}

func TestPeerStreamInvocationUnsupported(t *testing.T) {
	addr := freeUDPAddr(t)

	srvTLS, cliTLS := peerTLSPair(t)

	// A server with only an object handler does not support stream invocation
	ps := NewServer(ServerConfig{
		Bind:      addr,
		TLSConfig: srvTLS,
		HostID:    func() string { return "host-b" },
		Handler:   echoHandler,
		Log:       slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	var perr *protocol.Error
	deadline := time.Now().Add(10 * time.Second)
	for {
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		req := protocol.InvokeActorRequest{
			TargetHostID: "host-b",
			ActorType:    "T",
			ActorID:      "a1",
			Method:       "stream",
		}
		_, _, perr = pc.InvokeStream(reqCtx, addr, req, bytes.NewReader([]byte("body")))
		reqCancel()
		// Retry only transport failures while the server is starting
		// A structured reply ends the loop
		if perr == nil || perr.Code != protocol.ErrCodeRetryLater || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.NotNil(t, perr)
	assert.Equal(t, protocol.ErrCodeInvokeModeUnsupported, perr.Code)
}

// partialThenFailStreamHandler writes part of the response body and then fails, simulating an actor whose stream invocation fails after it has started writing
// The sleep gives the written bytes time to reach the caller so the test deterministically exercises the post-flush failure path
func partialThenFailStreamHandler(_ context.Context, _ protocol.InvokeActorRequest, _ io.Reader, w actor.StreamResponseWriter) *protocol.Error {
	w.SetContentType("application/test")
	_, err := w.Write([]byte("partial-but-incomplete-response-body"))
	if err != nil {
		return protocol.NewErrorf(protocol.ErrCodeInvokeFailed, "failed to write response: %v", err)
	}

	time.Sleep(200 * time.Millisecond)
	return protocol.NewError(protocol.ErrCodeInvokeFailed, "boom after the body started")
}

// TestPeerStreamInvocationMidStreamFailure verifies that a mid-stream actor failure is surfaced to the caller as a read error rather than a clean, truncated success
func TestPeerStreamInvocationMidStreamFailure(t *testing.T) {
	addr := freeUDPAddr(t)

	srvTLS, cliTLS := peerTLSPair(t)

	ps := NewServer(ServerConfig{
		Bind:          addr,
		TLSConfig:     srvTLS,
		HostID:        func() string { return "host-b" },
		StreamHandler: partialThenFailStreamHandler,
		Log:           slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	// Retry until the server accepts the invocation and hands back a response body
	// The context of the successful attempt stays alive while the body is read, since it bounds the read too
	var (
		respBody io.ReadCloser
		perr     *protocol.Error
	)
	deadline := time.Now().Add(10 * time.Second)
	for {
		req := protocol.InvokeActorRequest{
			TargetHostID: "host-b",
			ActorType:    "T",
			ActorID:      "a1",
			Method:       "stream",
		}
		reqCtx, reqCancel := context.WithTimeout(ctx, 10*time.Second)
		_, respBody, perr = pc.InvokeStream(reqCtx, addr, req, bytes.NewReader([]byte("request")))
		if perr == nil {
			defer reqCancel()
			break
		}
		reqCancel()
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.Nil(t, perr, "the metadata frame is sent before the failure, so the invocation call itself succeeds")
	require.NotNil(t, respBody)
	defer respBody.Close()

	// Reading the body must fail rather than return a clean EOF, so the caller never mistakes the truncated body for a complete response
	_, readErr := io.ReadAll(respBody)
	require.Error(t, readErr, "a mid-stream failure must surface as a read error, not a clean EOF")
	assert.ErrorIs(t, readErr, ErrStreamReset)
}

func TestPeerClientEvictsStaleSessionOnHostIDMismatchAndPrunesClosedSessions(t *testing.T) {
	addr := freeUDPAddr(t)
	cas, err := ca.MLDSA87Bundle([][]byte{peerTestPSK})
	require.NoError(t, err)
	pool := ca.NewCertPool(cas)

	srvHolder := newHostHolder(t, cas[0], pool, "host-old")
	cliTLS := hosttls.PeerClientTLSConfig(newHostHolder(t, cas[0], pool, "host-caller"), featurelevel.NewFloor())

	var activeHostID atomic.Pointer[string]
	oldID := "host-old"
	activeHostID.Store(&oldID)

	ps := NewServer(ServerConfig{
		Bind:          addr,
		TLSConfig:     hosttls.PeerServerTLSConfig(srvHolder, featurelevel.NewFloor()),
		HostID:        func() string { return *activeHostID.Load() },
		Handler:       echoHandler,
		StreamHandler: echoStreamHandler,
		Log:           slog.New(slog.DiscardHandler),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = ps.Run(ctx)
	}()

	pc := NewClient(ClientConfig{
		TLSConfig:   cliTLS,
		DialTimeout: 5 * time.Second,
		Log:         slog.New(slog.DiscardHandler),
	})
	defer pc.Close()

	// Warm the pooled session against host-old
	var perr *protocol.Error
	require.Eventually(t, func() bool {
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		_, perr = pc.InvokeObject(reqCtx, addr, protocol.InvokeActorRequest{
			TargetHostID: "host-old",
			ActorType:    "T",
			ActorID:      "a1",
			Method:       "echo",
		})
		reqCancel()
		return perr == nil
	}, 5*time.Second, 50*time.Millisecond)

	// Rotate the server's identity at the same address to host-new while the pooled QUIC session to host-old is still open
	newHolder := newHostHolder(t, cas[0], pool, "host-new")
	srvHolder.SetCertificate(newHolder.Certificate())
	newID := "host-new"
	activeHostID.Store(&newID)

	// Calling TargetHostID = "host-new" must evict the stale host-old session, redial immediately, and succeed
	reqCtx, reqCancel := context.WithTimeout(ctx, 3*time.Second)
	_, perr = pc.InvokeObject(reqCtx, addr, protocol.InvokeActorRequest{
		TargetHostID: "host-new",
		ActorType:    "T",
		ActorID:      "a1",
		Method:       "echo",
	})
	reqCancel()
	require.Nil(t, perr)

	// Shutting down the server closes the session and triggers automatic map cleanup via AfterFunc
	cancel()
	require.Eventually(t, func() bool {
		pc.sessionsMu.RLock()
		n := len(pc.sessions)
		pc.sessionsMu.RUnlock()
		return n == 0
	}, 5*time.Second, 25*time.Millisecond)
}

func TestPeerClientRetireSessionsLetsInFlightCallsFinish(t *testing.T) {
	// The "block" method holds the handler open until released, so the test can retire the session while the call is in flight
	started := make(chan struct{})
	release := make(chan struct{})
	addr, pc := startTestPeerServer(t, ServerConfig{
		Handler: func(_ context.Context, req protocol.InvokeActorRequest) (protocol.InvokeActorResponse, *protocol.Error) {
			if req.Method == "block" {
				close(started)
				<-release
			}
			return protocol.InvokeActorResponse{Data: req.Data}, nil
		},
	})

	baseReq := protocol.InvokeActorRequest{
		TargetHostID: "host-b",
		ActorType:    "T",
		ActorID:      "a1",
		Mode:         protocol.InvocationModeObject,
	}

	// Warm up with a quick echo, retrying until the server is accepting connections
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		req := baseReq
		req.Method = "echo"
		reqCtx, reqCancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer reqCancel()
		_, perr := pc.InvokeObject(reqCtx, addr, req)
		assert.Nil(c, perr)
	}, 10*time.Second, 100*time.Millisecond)
	pc.sessionsMu.RLock()
	first := pc.sessions[addr]
	pc.sessionsMu.RUnlock()
	require.NotNil(t, first)

	// Start a call that blocks in the handler on the pooled session
	type result struct {
		resp protocol.InvokeActorResponse
		perr *protocol.Error
	}
	inflight := make(chan result, 1)
	go func() {
		req := baseReq
		req.Method = "block"
		req.Data = []byte("payload")
		resp, perr := pc.InvokeObject(t.Context(), addr, req)
		inflight <- result{resp: resp, perr: perr}
	}()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight invocation did not start")
	}

	// Retiring the sessions makes the next call dial a fresh one
	pc.RetireSessions()
	req := baseReq
	req.Method = "echo"
	req.Data = []byte("fresh")
	resp, perr := pc.InvokeObject(t.Context(), addr, req)
	require.Nil(t, perr)
	assert.Equal(t, []byte("fresh"), resp.Data)
	pc.sessionsMu.RLock()
	second := pc.sessions[addr]
	pc.sessionsMu.RUnlock()
	assert.NotSame(t, first, second)

	// The call already running on the retired session still finishes normally
	close(release)
	select {
	case res := <-inflight:
		require.Nil(t, res.perr, "a call running on a retired session must finish normally")
		assert.Equal(t, []byte("payload"), res.resp.Data)
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight invocation did not complete")
	}

	// Closing the client closes the retired session too
	pc.Close()
	select {
	case <-first.Context().Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the retired session was not closed with the client")
	}
}
