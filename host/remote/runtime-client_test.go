package remote

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/hosttls"
	"github.com/italypaleale/francis/internal/legacycrypto"
	"github.com/italypaleale/francis/internal/runtime"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
	"github.com/italypaleale/francis/internal/wt"
	"github.com/italypaleale/francis/protocol"
)

// freeUDPAddr returns a localhost address with a currently-free UDP port
func freeUDPAddr(t *testing.T) string {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := pc.LocalAddr().String()
	require.NoError(t, pc.Close())
	return addr
}

// testBootstrap returns a fresh holder, the host bootstrap PSK, and the runtime client TLS config bound to that holder
func testBootstrap(t *testing.T) (*certholder.Holder, *bootstrapauth.PSK, *tls.Config) {
	t.Helper()
	holder := certholder.New(nil, nil)
	psk, err := bootstrapauth.NewPSK(testHostPSK)
	require.NoError(t, err)
	return holder, psk, hosttls.RuntimeClientTLSConfig(holder, featurelevel.NewFloor())
}

// testRuntimeServerTLS builds a server TLS config presenting an Ed25519 runtime certificate signed by the test CA, like a cluster that hasn't switched yet
func testRuntimeServerTLS(t *testing.T) *tls.Config {
	t.Helper()
	cas, err := legacycrypto.Ed25519Bundle([][]byte{testRuntimePSK})
	require.NoError(t, err)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	der, err := cas[0].IssueWorkloadCert(ca.RuntimeURI("test"), pub, time.Hour)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}},
	}
}

// TestRuntimeClientIntegration exercises the host-to-runtime client against a real runtime over WebTransport
func TestRuntimeClientIntegration(t *testing.T) {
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
		runtime.WithHostBootstrapPSK(testHostPSK),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	rtErr := make(chan error, 1)
	go func() {
		rtErr <- rt.Run(ctx)
	}()

	// The client bootstraps with the host PSK, then reconnects over mTLS using the issued certificate
	holder, psk, clientTLS := testBootstrap(t)

	alarmCh := make(chan protocol.ExecuteAlarmRequest, 1)
	rc := newRuntimeClient(runtimeClientConfig{
		addresses:    []string{addr},
		peerAddress:  "127.0.0.1:7000",
		actorTypes:   []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
		tlsConfig:    clientTLS,
		holder:       holder,
		bootstrapPSK: psk,
		minBackoff:   50 * time.Millisecond,
		log:          slog.New(slog.DiscardHandler),
		handlers: runtimeHandlers{
			executeAlarm: func(_ context.Context, req protocol.ExecuteAlarmRequest) (protocol.ExecuteAlarmResponse, *protocol.Error) {
				select {
				case alarmCh <- req:
				default:
				}
				return protocol.ExecuteAlarmResponse{ExecutionTimeUnixMs: time.Now().UnixMilli()}, nil
			},
		},
	})
	go func() {
		_ = rc.Run(ctx)
	}()

	// Wait until the client has registered with the runtime
	select {
	case <-rc.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("client did not connect to the runtime")
	}
	require.NotEmpty(t, rc.HostID())

	reqCtx, reqCancel := context.WithTimeout(ctx, 5*time.Second)
	defer reqCancel()

	// State round-trips through the runtime
	require.NoError(t, rc.SetState(reqCtx, protocol.SetStateRequest{
		ActorRef: protocol.ActorRef{ActorType: "T", ActorID: "a1"},
		Data:     []byte("hello"),
	}))
	st, err := rc.GetState(reqCtx, protocol.GetStateRequest{ActorRef: protocol.ActorRef{ActorType: "T", ActorID: "a1"}})
	require.NoError(t, err)
	assert.Equal(t, []byte("hello"), st.Data)

	// Exceed the runtime's initial QUIC stream allowance to prove completed requests return their stream credit
	streamCtx, streamCancel := context.WithTimeout(ctx, 30*time.Second)
	for range 520 {
		st, err = rc.GetState(streamCtx, protocol.GetStateRequest{ActorRef: protocol.ActorRef{ActorType: "T", ActorID: "a1"}})
		require.NoError(t, err)
	}
	streamCancel()

	// A lookup resolves to this host's peer address
	lk, err := rc.LookupActor(reqCtx, protocol.LookupActorRequest{ActorType: "T", ActorID: "a1"})
	require.NoError(t, err)
	assert.Equal(t, rc.HostID(), lk.HostID)
	assert.Equal(t, "127.0.0.1:7000", lk.Address)

	// Setting an already-due alarm makes the runtime dispatch ExecuteAlarm back to this host
	require.NoError(t, rc.SetAlarm(reqCtx, protocol.SetAlarmRequest{
		AlarmRef:        protocol.AlarmRef{ActorType: "T", ActorID: "a1", Name: "wake"},
		AlarmProperties: protocol.AlarmProperties{DueTimeUnixMs: time.Now().Add(-time.Second).UnixMilli()},
	}))

	select {
	case got := <-alarmCh:
		assert.Equal(t, "a1", got.ActorID)
		assert.Equal(t, "wake", got.Name)
	case <-time.After(10 * time.Second):
		t.Fatal("runtime did not dispatch the due alarm to the host")
	}

	// A missing-state lookup surfaces the structured protocol error
	_, err = rc.GetState(reqCtx, protocol.GetStateRequest{ActorRef: protocol.ActorRef{ActorType: "T", ActorID: "missing"}})
	require.ErrorIs(t, err, protocol.NewError(protocol.ErrCodeStateNotFound, ""))

	// Shut down and confirm the runtime stops cleanly
	cancel()
	select {
	case <-rtErr:
	case <-time.After(10 * time.Second):
		t.Fatal("runtime did not shut down")
	}
}

// startRejectingRuntime starts a minimal WebTransport server that rejects every registration with the given error code
// It returns the address the client should dial
func startRejectingRuntime(t *testing.T, code protocol.ErrorCode) string {
	t.Helper()

	addr := freeUDPAddr(t)
	serverTLS := testRuntimeServerTLS(t)

	mux := http.NewServeMux()
	wtServer := wt.NewServer(addr, serverTLS, mux)
	mux.HandleFunc(protocol.RuntimeConnectPath, func(w http.ResponseWriter, r *http.Request) {
		session, uErr := wtServer.Upgrade(w, r)
		if uErr != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		// The first stream carries the registration handshake - read it and reject it
		stream, sErr := session.AcceptStream(r.Context())
		if sErr != nil {
			return
		}
		req, rErr := protocol.ReadMessageWithTimeout(stream, 5*time.Second, protocol.MaxMessageSize)
		if rErr != nil {
			_ = stream.Close()
			return
		}
		_ = protocol.WriteMessage(stream, req.ErrorReply(protocol.NewError(code, "registration rejected")))
		_ = stream.Close()

		// Hold the session open until the client tears it down after receiving the rejection
		<-session.Context().Done()
	})

	go func() {
		_ = wtServer.ListenAndServe()
	}()
	t.Cleanup(func() {
		_ = wtServer.Close()
	})

	return addr
}

// TestRuntimeClientCanReconnect verifies the reconnect-vs-bootstrap selection: only a certificate with enough lifetime left reconnects over mTLS
// An expired or soon-to-expire certificate must fall back to bootstrap, so an outage longer than the cert lifetime can never strand the host on a doomed mTLS reconnect loop
func TestRuntimeClientCanReconnect(t *testing.T) {
	now := time.Now()
	fakeClock := clocktesting.NewFakeClock(now)

	newClient := func(cert *tls.Certificate) *runtimeClient {
		holder := certholder.New(nil, nil)
		if cert != nil {
			holder.SetCertificate(cert)
		}
		return newRuntimeClient(runtimeClientConfig{
			holder: holder,
			clock:  fakeClock,
			log:    slog.New(slog.DiscardHandler),
		})
	}

	certExpiringAt := func(notAfter time.Time) *tls.Certificate {
		return &tls.Certificate{Leaf: &x509.Certificate{NotAfter: notAfter}}
	}

	t.Run("no certificate bootstraps", func(t *testing.T) {
		ok := newClient(nil).canReconnect()
		assert.False(t, ok)
	})

	t.Run("certificate without a parsed leaf bootstraps", func(t *testing.T) {
		ok := newClient(&tls.Certificate{}).canReconnect()
		assert.False(t, ok)
	})

	t.Run("certificate with ample lifetime reconnects", func(t *testing.T) {
		ok := newClient(certExpiringAt(now.Add(time.Hour))).canReconnect()
		assert.True(t, ok)
	})

	t.Run("expired certificate bootstraps", func(t *testing.T) {
		ok := newClient(certExpiringAt(now.Add(-time.Minute))).canReconnect()
		assert.False(t, ok)
	})

	t.Run("certificate within the reconnect margin bootstraps", func(t *testing.T) {
		ok := newClient(certExpiringAt(now.Add(reconnectCertMargin / 2))).canReconnect()
		assert.False(t, ok)
	})
}

// TestRuntimeClientReconnectIdentity verifies that an mTLS reconnect keeps its key and replaces its certificate only when the host identity changes
// A provider may replace an expired host registration instead of reattaching it, so retaining the old certificate would make every later reconnect fail authentication
func TestRuntimeClientReconnectIdentity(t *testing.T) {
	cas, err := legacycrypto.Ed25519Bundle([][]byte{testRuntimePSK})
	require.NoError(t, err)

	for _, tc := range []struct {
		name       string
		hostID     string
		reattached bool
	}{
		{name: "reattach keeps certificate", hostID: "old-host", reattached: true},
		{name: "identity reset replaces certificate", hostID: "new-host", reattached: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldPub, oldPriv, keyErr := ed25519.GenerateKey(rand.Reader)
			require.NoError(t, keyErr)
			oldDER, issueErr := cas[0].IssueWorkloadCert(ca.HostURI("old-host"), oldPub, time.Hour)
			require.NoError(t, issueErr)
			oldLeaf, parseErr := x509.ParseCertificate(oldDER)
			require.NoError(t, parseErr)

			oldCert := &tls.Certificate{
				Certificate: [][]byte{oldDER},
				PrivateKey:  oldPriv,
				Leaf:        oldLeaf,
			}
			holder := certholder.New(oldCert, ca.NewCertPool(cas))
			rc := newRuntimeClient(runtimeClientConfig{
				peerAddress: "127.0.0.1:7002",
				actorTypes:  []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
				holder:      holder,
				log:         slog.New(slog.DiscardHandler),
			})
			rc.hostID = "old-host"

			var registration protocol.RegisterHostRequest
			hostStream, runtimeStream := net.Pipe()
			defer hostStream.Close()
			defer runtimeStream.Close()
			serve := func() error {
				req, serveErr := protocol.ReadMessage(runtimeStream)
				if serveErr != nil {
					return serveErr
				}
				serveErr = req.DecodePayload(&registration)
				if serveErr != nil {
					return serveErr
				}

				resp := protocol.RegisterHostResponse{
					HostID:          tc.hostID,
					Reattached:      tc.reattached,
					ProtocolVersion: req.ProtocolVersion,
					CABundlePEM: [][]byte{
						cas[0].CertPEM(),
					},
				}
				if !tc.reattached {
					resp.WorkloadCertDER, serveErr = cas[0].IssueWorkloadCert(ca.HostURI(tc.hostID), ed25519.PublicKey(registration.WorkloadPubKey), time.Hour)
					if serveErr != nil {
						return serveErr
					}
				}
				response, serveErr := req.ReplyWith(protocol.KindRegisterHostResponse, resp)
				if serveErr != nil {
					return serveErr
				}
				return protocol.WriteMessage(runtimeStream, response)
			}
			serverErr := make(chan error, 1)
			go func() {
				serverErr <- serve()
			}()

			out, reconnectErr := rc.reconnect(t.Context(), hostStream, protocol.ProtocolVersionV1, ca.AlgorithmEd25519)
			require.NoError(t, reconnectErr)
			require.NoError(t, <-serverErr)
			assert.Equal(t, tc.hostID, out.HostID)
			assert.Equal(t, tc.reattached, out.Reattached)
			assert.Equal(t, "old-host", registration.PreviousHostID)
			assert.Equal(t, oldPub, ed25519.PublicKey(registration.WorkloadPubKey))

			installed := holder.Certificate()
			require.NotNil(t, installed)
			require.NotNil(t, installed.Leaf)
			installedHostID, hostIDErr := ca.HostIDFromCert(installed.Leaf)
			require.NoError(t, hostIDErr)
			assert.Equal(t, tc.hostID, installedHostID)
			installedPub, ok := installed.Leaf.PublicKey.(ed25519.PublicKey)
			require.True(t, ok)
			assert.Equal(t, oldPub, installedPub)
			assert.Equal(t, oldPriv, installed.PrivateKey)
			if tc.reattached {
				assert.Same(t, oldCert, installed)
			} else {
				assert.NotSame(t, oldCert, installed)
			}
		})
	}
}

// TestRuntimeClientFailsFastOnPermanentRegistrationRejection verifies that a permanent registration rejection stops the reconnect loop instead of spinning forever
func TestRuntimeClientFailsFastOnPermanentRegistrationRejection(t *testing.T) {
	addr := startRejectingRuntime(t, protocol.ErrCodeProtocolVersion)

	holder, psk, clientTLS := testBootstrap(t)

	rc := newRuntimeClient(runtimeClientConfig{
		addresses:    []string{addr},
		peerAddress:  "127.0.0.1:7001",
		actorTypes:   []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
		tlsConfig:    clientTLS,
		holder:       holder,
		bootstrapPSK: psk,
		minBackoff:   50 * time.Millisecond,
		log:          slog.New(slog.DiscardHandler),
	})

	runErr := make(chan error, 1)
	go func() {
		runErr <- rc.Run(t.Context())
	}()

	// A permanent rejection must stop Run quickly rather than reconnecting forever
	select {
	case rErr := <-runErr:
		require.Error(t, rErr)
		assert.ErrorIs(t, rErr, errFatalRegistration)
		assert.True(t, isProtocolErrorCode(rErr, protocol.ErrCodeProtocolVersion), "the fatal error should carry the protocol-version code")
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not fail fast on a permanent registration rejection")
	}

	// Ready never closes, because the host never successfully registered
	select {
	case <-rc.Ready():
		t.Fatal("Ready must not close when registration is permanently rejected")
	default:
	}
}

func TestRuntimeClientKeepsRetryingWhileClusterLocked(t *testing.T) {
	addr := startRejectingRuntime(t, protocol.ErrCodeClusterLocked)

	holder, psk, clientTLS := testBootstrap(t)
	logs := &recordingHandler{}

	rc := newRuntimeClient(runtimeClientConfig{
		addresses:    []string{addr},
		peerAddress:  "127.0.0.1:7001",
		actorTypes:   []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
		tlsConfig:    clientTLS,
		holder:       holder,
		bootstrapPSK: psk,
		minBackoff:   10 * time.Millisecond,
		maxBackoff:   50 * time.Millisecond,
		log:          slog.New(logs),
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runErr := make(chan error, 1)
	go func() {
		runErr <- rc.Run(ctx)
	}()

	// The host keeps trying to register, and reports the lock only once rather than as a failure on every attempt
	require.Eventually(t, func() bool {
		return logs.count("Cluster is still locked for exclusive access") >= 2
	}, 15*time.Second, 10*time.Millisecond)
	assert.Equal(t, 1, logs.count("Cluster is locked for exclusive access - will keep trying to register until it's released"))
	assert.Zero(t, logs.count("Runtime connection failed, will reconnect"))

	// A locked cluster isn't a permanent rejection, so Run is still going
	select {
	case rErr := <-runErr:
		require.FailNow(t, "Run returned while the cluster was locked", "error: %v", rErr)
	default:
	}

	// Run stops once the host shuts down
	cancel()
	select {
	case rErr := <-runErr:
		if rErr != nil {
			require.ErrorIs(t, rErr, context.Canceled)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop after its context was canceled")
	}
}

// recordingHandler is a slog.Handler that keeps the messages it receives, at every level
type recordingHandler struct {
	mu       sync.Mutex
	messages []string
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.messages = append(h.messages, r.Message)
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler {
	return h
}

func (h *recordingHandler) WithGroup(string) slog.Handler {
	return h
}

// count returns how many times a message was logged
func (h *recordingHandler) count(message string) int {
	h.mu.Lock()
	defer h.mu.Unlock()

	n := 0
	for _, m := range h.messages {
		if m == message {
			n++
		}
	}
	return n
}

func TestDispatchInboundChecksSessionIdentity(t *testing.T) {
	// The handler records whether it ran, so the test can assert that rejected requests never reach it
	var called bool
	rc := newRuntimeClient(runtimeClientConfig{
		addresses: []string{"127.0.0.1:1"},
		handlers: runtimeHandlers{
			terminateActor: func(context.Context, protocol.TerminateActorRequest) (protocol.TerminateActorResponse, *protocol.Error) {
				called = true
				return protocol.TerminateActorResponse{NotActive: true}, nil
			},
		},
	})
	identity := sessionIdentity{hostID: "host-1", sessionID: "session-2"}

	tests := []struct {
		name      string
		hostID    string
		sessionID string
		wantCode  protocol.ErrorCode
	}{
		{name: "matching identity", hostID: "host-1", sessionID: "session-2"},
		{name: "unstamped request", hostID: "", sessionID: ""},
		{name: "superseded session", hostID: "host-1", sessionID: "session-1", wantCode: protocol.ErrCodeSessionSuperseded},
		{name: "different host", hostID: "host-9", sessionID: "session-2", wantCode: protocol.ErrCodeHostMismatch},
		{name: "superseded session wins over different host", hostID: "host-9", sessionID: "session-1", wantCode: protocol.ErrCodeSessionSuperseded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			called = false

			req, err := protocol.NewRequest(protocol.KindTerminateActor, protocol.TerminateActorRequest{ActorType: "a", ActorID: "1"})
			require.NoError(t, err)
			req.HostID = tt.hostID
			req.SessionID = tt.sessionID

			resp := rc.dispatchInbound(t.Context(), req, identity)
			perr, isErr := resp.AsError()

			if tt.wantCode == "" {
				assert.False(t, isErr, "unexpected error %v", perr)
				assert.Equal(t, protocol.KindTerminateActorResponse, resp.Kind)
				assert.True(t, called)

				// The handler's result is relayed to the runtime
				var out protocol.TerminateActorResponse
				err = resp.DecodePayload(&out)
				require.NoError(t, err)
				assert.True(t, out.NotActive)
				return
			}

			require.True(t, isErr)
			assert.Equal(t, tt.wantCode, perr.Code)
			assert.False(t, called, "handler must not run for a rejected request")
		})
	}
}

func TestReplyRetryLater(t *testing.T) {
	// A pipe stands in for the WebTransport stream, since it offers the same read, write, and deadline methods
	hostSide, runtimeSide := net.Pipe()
	defer hostSide.Close()
	defer runtimeSide.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		replyRetryLater(hostSide)
	}()

	// Send a request as the runtime would, then read the correlated reply
	req, err := protocol.NewRequest(protocol.KindExecuteAlarm, protocol.ExecuteAlarmRequest{})
	require.NoError(t, err)
	err = runtimeSide.SetDeadline(time.Now().Add(5 * time.Second))
	require.NoError(t, err)
	err = protocol.WriteMessage(runtimeSide, req)
	require.NoError(t, err)

	resp, err := protocol.ReadMessage(runtimeSide)
	require.NoError(t, err)
	<-done

	perr, isErr := resp.AsError()
	require.True(t, isErr)
	assert.Equal(t, protocol.ErrCodeRetryLater, perr.Code)

	retryAfter, ok := perr.RetryAfter()
	require.True(t, ok)
	assert.Equal(t, time.Second, retryAfter)
}

func TestWarnInboundRejectedIsRateLimited(t *testing.T) {
	clk := clocktesting.NewFakeClock(time.Now())
	rc := newRuntimeClient(runtimeClientConfig{
		addresses: []string{"127.0.0.1:1"},
		clock:     clk,
	})

	// The first rejection warns immediately and resets the counter
	rc.warnInboundRejected(t.Context())
	assert.Equal(t, int64(0), rc.inboundRejected.Load())

	// Rejections within the interval are only counted
	rc.warnInboundRejected(t.Context())
	rc.warnInboundRejected(t.Context())
	assert.Equal(t, int64(2), rc.inboundRejected.Load())

	// Once the interval elapses, the next rejection warns and reports the accumulated count
	clk.Step(inboundRejectWarnInterval)
	rc.warnInboundRejected(t.Context())
	assert.Equal(t, int64(0), rc.inboundRejected.Load())
}
