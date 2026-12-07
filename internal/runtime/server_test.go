package runtime

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/channelbind"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/tls/ca"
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

func TestRuntimeServerImmediateShutdown(t *testing.T) {
	rt, _ := newTestRuntime(t)

	// Repeat the canceled startup path so the race detector exercises shutdown at every point in server initialization
	for range 100 {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := rt.runServer(ctx)
		require.NoError(t, err)
	}
}

// runRuntimeServer starts a Runtime over WebTransport on a free port and returns it, its provider, and its address
func runRuntimeServer(t *testing.T, extraOpts ...RuntimeOption) (*Runtime, *standalone.StandaloneMemory, string) {
	t.Helper()

	addr := freeUDPAddr(t)
	prov, err := standalone.NewStandaloneMemory(slog.New(slog.DiscardHandler), standalone.StandaloneMemoryOptions{}, components.ProviderConfig{
		HostHealthCheckDeadline:   20 * time.Second,
		AlarmsLeaseDuration:       20 * time.Second,
		AlarmsFetchAheadInterval:  2500 * time.Millisecond,
		AlarmsFetchAheadBatchSize: 25,
	})
	require.NoError(t, err)

	// A long poll interval keeps the alarm fetcher quiet, since these tests only exercise the session lifecycle
	// The tests act as hosts of releases before the ML-DSA-87 switch, so the runtime holds the cluster on Ed25519 the way an upgrade with forceLegacyCrypto does, unless a test overrides it
	opts := append([]RuntimeOption{WithBind(addr), WithAlarmsPollInterval(time.Hour), WithForceLegacyCrypto(true)}, baseRuntimeOpts()...)
	opts = append(opts, extraOpts...)
	rt, err := NewRuntime(prov, opts...)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go func() {
		_ = rt.Run(ctx)
	}()

	return rt, prov, addr
}

// blockingUnregisterProvider holds session teardown inside the provider so shutdown tests can observe whether Runtime.Run waits for it
type blockingUnregisterProvider struct {
	components.ActorProvider

	started chan struct{}
	release chan struct{}
}

func (p *blockingUnregisterProvider) UnregisterHost(ctx context.Context, hostID string, opts components.UnregisterHostOpts) error {
	close(p.started)
	<-p.release
	return p.ActorProvider.UnregisterHost(ctx, hostID, opts)
}

// dialRuntime dials the runtime's WebTransport endpoint, retrying until the server is accepting connections
func dialRuntime(t *testing.T, ctx context.Context, addr string) *webtransport.Session {
	t.Helper()

	// The host verifies the runtime, so a test dialer skips verification and presents no client certificate, exercising the bootstrap path
	cliTLS := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{http3.NextProtoH3},
		InsecureSkipVerify: true, //nolint:gosec // G402: test-only dialer exercises the unauthenticated bootstrap path
	}
	return dialRuntimeWithTLS(t, ctx, addr, cliTLS)
}

// dialRuntimeWithTLS dials the runtime with the supplied TLS identity, retrying until the server is accepting connections
func dialRuntimeWithTLS(t *testing.T, ctx context.Context, addr string, cliTLS *tls.Config) *webtransport.Session {
	t.Helper()

	dialer := wt.NewDialer(cliTLS)
	t.Cleanup(func() {
		_ = dialer.Close()
	})

	url := "https://" + addr + protocol.RuntimeConnectPath
	deadline := time.Now().Add(15 * time.Second)
	for {
		dctx, dcancel := context.WithTimeout(ctx, 2*time.Second)
		// The returned session owns the underlying stream, so the HTTP response body must not be closed here
		rsp, session, derr := dialer.Dial(dctx, url, nil) //nolint:bodyclose
		dcancel()
		if derr == nil && rsp.StatusCode >= 200 && rsp.StatusCode < 300 {
			return session
		}
		if session != nil {
			_ = session.CloseWithError(0, "")
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("could not dial runtime at %s: %v", addr, derr)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// registerOnSession runs the PSK bootstrap handshake on the session's first stream and returns the runtime's response
// newV1Request builds a registration frame at protocol v1, the way releases before the ML-DSA-87 switch send it
// These tests act as such hosts, with Ed25519 workload keys, which also covers compatibility with them
func newV1Request(kind string, payload any) (*protocol.Envelope, error) {
	env, err := protocol.NewRequest(kind, payload)
	if err != nil {
		return nil, err
	}
	env.ProtocolVersion = protocol.ProtocolVersionV1
	return env, nil
}

func registerOnSession(t *testing.T, ctx context.Context, session *webtransport.Session) protocol.RegisterHostResponse {
	t.Helper()
	out, _ := registerOnSessionWithKey(t, ctx, session)
	return out
}

// registerOnSessionWithKey runs the PSK bootstrap handshake and returns both the runtime's response and the private key matching the issued certificate
func registerOnSessionWithKey(t *testing.T, ctx context.Context, session *webtransport.Session) (protocol.RegisterHostResponse, ed25519.PrivateKey) {
	t.Helper()

	stream, err := session.OpenStreamSync(ctx)
	require.NoError(t, err)
	defer stream.Close()

	// Run the PSK challenge-response, bound to this session's channel binding
	psk, err := bootstrapauth.NewPSK(testHostPSK)
	require.NoError(t, err)
	cb, err := channelbind.Export(session)
	require.NoError(t, err)
	clientNonce, err := bootstrapauth.Nonce()
	require.NoError(t, err)

	begin, err := newV1Request(protocol.KindRegisterHostAuth, protocol.RegisterAuthBeginRequest{
		Method:      bootstrapauth.MethodPSK,
		ClientNonce: clientNonce,
	})
	require.NoError(t, err)
	challengeEnv, err := protocol.RoundTrip(ctx, stream, begin)
	require.NoError(t, err)
	_, isErr := challengeEnv.AsError()
	require.False(t, isErr)
	var challenge protocol.RegisterAuthChallengeResponse
	require.NoError(t, challengeEnv.DecodePayload(&challenge))
	require.Len(t, challenge.ServerNonce, bootstrapauth.NonceSize)

	// Generate a workload key the runtime signs into a certificate
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	proof := psk.ClientProof(cb, clientNonce, challenge.ServerNonce)

	req, err := newV1Request(protocol.KindRegisterHost, protocol.RegisterHostRequest{
		Address:        "10.9.0.1:1",
		ActorTypes:     []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
		Auth:           protocol.RegisterAuth{Method: bootstrapauth.MethodPSK, Proof: proof},
		WorkloadPubKey: pub,
	})
	require.NoError(t, err)

	resp, err := protocol.RoundTrip(ctx, stream, req)
	require.NoError(t, err)
	perr, isErr := resp.AsError()
	require.False(t, isErr, "registration should succeed: %v", perr)

	var out protocol.RegisterHostResponse
	err = resp.DecodePayload(&out)
	require.NoError(t, err)
	require.True(t, psk.VerifyServerProof(cb, clientNonce, challenge.ServerNonce, out.ServerProof))
	return out, priv
}

// reconnectOnSession performs an mTLS registration using the identity presented by the session
func reconnectOnSession(t *testing.T, ctx context.Context, session *webtransport.Session, previousHostID string, pub ed25519.PublicKey) protocol.RegisterHostResponse {
	t.Helper()

	stream, err := session.OpenStreamSync(ctx)
	require.NoError(t, err)
	defer stream.Close()

	req, err := newV1Request(protocol.KindRegisterHost, protocol.RegisterHostRequest{
		PreviousHostID: previousHostID,
		Address:        "10.9.0.1:1",
		ActorTypes:     []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
		WorkloadPubKey: pub,
	})
	require.NoError(t, err)

	resp, err := protocol.RoundTrip(ctx, stream, req)
	require.NoError(t, err)
	perr, isErr := resp.AsError()
	require.False(t, isErr, "registration should succeed: %v", perr)

	var out protocol.RegisterHostResponse
	err = resp.DecodePayload(&out)
	require.NoError(t, err)
	return out
}

func TestRegisterIssuesCertificateOnlyAfterIdentityReset(t *testing.T) {
	_, prov, addr := runRuntimeServer(t)

	// Bootstrap once to obtain the identity used for both reconnects
	bootstrapSession := dialRuntime(t, t.Context(), addr)
	registered, priv := registerOnSessionWithKey(t, t.Context(), bootstrapSession)
	leaf, err := x509.ParseCertificate(registered.WorkloadCertDER)
	require.NoError(t, err)
	pub, ok := leaf.PublicKey.(ed25519.PublicKey)
	require.True(t, ok)
	clientCert := tls.Certificate{Certificate: [][]byte{registered.WorkloadCertDER}, PrivateKey: priv, Leaf: leaf}
	clientTLS := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{http3.NextProtoH3},
		Certificates:       []tls.Certificate{clientCert},
		InsecureSkipVerify: true, //nolint:gosec // G402: this test exercises client-certificate behavior, not runtime-certificate verification
	}

	// Reattaching the live registration keeps the certificate already held by the host
	reattachSession := dialRuntimeWithTLS(t, t.Context(), addr, clientTLS)
	reattached := reconnectOnSession(t, t.Context(), reattachSession, registered.HostID, pub)
	assert.True(t, reattached.Reattached)
	assert.Equal(t, registered.HostID, reattached.HostID)
	assert.Empty(t, reattached.WorkloadCertDER)

	// Removing the registration makes the same authenticated reconnect receive a new identity
	err = prov.UnregisterHost(t.Context(), registered.HostID, components.UnregisterHostOpts{})
	require.NoError(t, err)
	resetSession := dialRuntimeWithTLS(t, t.Context(), addr, clientTLS)
	reset := reconnectOnSession(t, t.Context(), resetSession, registered.HostID, pub)
	assert.False(t, reset.Reattached)
	assert.NotEqual(t, registered.HostID, reset.HostID)
	require.NotEmpty(t, reset.WorkloadCertDER)

	// The replacement certificate binds the existing key to the newly assigned host identity
	resetLeaf, err := x509.ParseCertificate(reset.WorkloadCertDER)
	require.NoError(t, err)
	resetHostID, err := ca.HostIDFromCert(resetLeaf)
	require.NoError(t, err)
	assert.Equal(t, reset.HostID, resetHostID)
	resetPub, ok := resetLeaf.PublicKey.(ed25519.PublicKey)
	require.True(t, ok)
	assert.Equal(t, pub, resetPub)
}

// pskBootstrap runs the PSK challenge-response on the session and sends a registration carrying the given previous host ID and address
// It returns the runtime's success response, or the structured error the runtime replied with
func pskBootstrap(t *testing.T, ctx context.Context, session *webtransport.Session, prevHostID string, address string) (protocol.RegisterHostResponse, *protocol.Error) {
	t.Helper()

	stream, err := session.OpenStreamSync(ctx)
	require.NoError(t, err)
	defer stream.Close()

	// Run the PSK challenge-response, bound to this session's channel binding
	psk, err := bootstrapauth.NewPSK(testHostPSK)
	require.NoError(t, err)
	cb, err := channelbind.Export(session)
	require.NoError(t, err)
	clientNonce, err := bootstrapauth.Nonce()
	require.NoError(t, err)

	begin, err := newV1Request(protocol.KindRegisterHostAuth, protocol.RegisterAuthBeginRequest{
		Method:      bootstrapauth.MethodPSK,
		ClientNonce: clientNonce,
	})
	require.NoError(t, err)
	challengeEnv, err := protocol.RoundTrip(ctx, stream, begin)
	require.NoError(t, err)
	_, isErr := challengeEnv.AsError()
	require.False(t, isErr)
	var challenge protocol.RegisterAuthChallengeResponse
	require.NoError(t, challengeEnv.DecodePayload(&challenge))
	require.Len(t, challenge.ServerNonce, bootstrapauth.NonceSize)

	// Generate a workload key the runtime signs into a certificate
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	proof := psk.ClientProof(cb, clientNonce, challenge.ServerNonce)

	req, err := newV1Request(protocol.KindRegisterHost, protocol.RegisterHostRequest{
		PreviousHostID: prevHostID,
		Address:        address,
		ActorTypes:     []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
		Auth:           protocol.RegisterAuth{Method: bootstrapauth.MethodPSK, Proof: proof},
		WorkloadPubKey: pub,
	})
	require.NoError(t, err)

	resp, err := protocol.RoundTrip(ctx, stream, req)
	require.NoError(t, err)
	perr, isErr := resp.AsError()
	if isErr {
		return protocol.RegisterHostResponse{}, perr
	}

	var out protocol.RegisterHostResponse
	require.NoError(t, resp.DecodePayload(&out))
	require.True(t, psk.VerifyServerProof(cb, clientNonce, challenge.ServerNonce, out.ServerProof))
	return out, nil
}

func TestRegisterIgnoresForgedPreviousHostIDOnBootstrap(t *testing.T) {
	rt, _, addr := runRuntimeServer(t)

	// A legitimate host bootstraps and is assigned a stable identity
	victimSession := dialRuntime(t, t.Context(), addr)
	victim := registerOnSession(t, t.Context(), victimSession)
	require.NotEmpty(t, victim.HostID)

	victimConn, ok := rt.hosts.Get(victim.HostID)
	require.True(t, ok)

	// An attacker presents the same cluster PSK but claims the victim's host ID and a different peer address
	attackerSession := dialRuntime(t, t.Context(), addr)
	attacker, perr := pskBootstrap(t, t.Context(), attackerSession, victim.HostID, "10.9.0.2:2")
	require.Nil(t, perr, "bootstrap should still succeed, just not as the victim")

	// The runtime must allocate a fresh identity rather than reattaching the bootstrap to the victim
	require.NotEqual(t, victim.HostID, attacker.HostID, "bootstrap must not take over another host's identity via PreviousHostID")
	require.False(t, attacker.Reattached, "a bootstrap registration must never reattach")

	// The victim's session must not have been superseded by the attacker's registration
	stillTracked, ok := rt.hosts.Get(victim.HostID)
	require.True(t, ok, "the victim host should still be tracked")
	require.Same(t, victimConn, stillTracked, "the victim's session must not be superseded by a forged bootstrap")
}

func TestRegisterRejectedWhileClusterLocked(t *testing.T) {
	_, prov, addr := runRuntimeServer(t)

	// An exclusive-access lease locks the cluster, as a restore does
	_, err := prov.AcquireExclusiveLease(t.Context(), "restore", time.Minute)
	require.NoError(t, err)

	// The registration is refused with its own code, so the host can tell the lock apart from a failure
	lockedSession := dialRuntime(t, t.Context(), addr)
	_, perr := pskBootstrap(t, t.Context(), lockedSession, "", "10.9.0.3:3")
	require.NotNil(t, perr)
	assert.Equal(t, protocol.ErrCodeClusterLocked, perr.Code)

	// The host can register once the lease is released
	err = prov.ReleaseExclusiveLease(t.Context(), "restore")
	require.NoError(t, err)
	session := dialRuntime(t, t.Context(), addr)
	registered, perr := pskBootstrap(t, t.Context(), session, "", "10.9.0.3:3")
	require.Nil(t, perr)
	assert.NotEmpty(t, registered.HostID)
}

// unregisterOnSession sends a graceful UnregisterHost on a new stream, stamped with the host identity the runtime assigned
func unregisterOnSession(t *testing.T, ctx context.Context, session *webtransport.Session, hostID string, sessionID string) {
	t.Helper()

	stream, err := session.OpenStreamSync(ctx)
	require.NoError(t, err)
	defer stream.Close()

	req, err := protocol.NewRequest(protocol.KindUnregisterHost, protocol.UnregisterHostRequest{})
	require.NoError(t, err)
	req.HostID = hostID
	req.SessionID = sessionID

	resp, err := protocol.RoundTrip(ctx, stream, req)
	require.NoError(t, err)
	_, isErr := resp.AsError()
	require.False(t, isErr)
	assert.Equal(t, protocol.KindUnregisterHostResponse, resp.Kind)
}

func TestServeSessionRegistersAndRemovesHostOnUngracefulDisconnect(t *testing.T) {
	rt, prov, addr := runRuntimeServer(t)

	session := dialRuntime(t, t.Context(), addr)
	reg := registerOnSession(t, t.Context(), session)
	require.NotEmpty(t, reg.HostID)

	// serveSession registered the host in the manager as part of the handshake
	_, ok := rt.hosts.Get(reg.HostID)
	require.True(t, ok, "the host should be tracked after registration")

	// Closing the session without unregistering is an ungraceful disconnect
	err := session.CloseWithError(0, "")
	require.NoError(t, err)

	// serveSession's teardown removes the host from the manager
	require.Eventually(t, func() bool {
		_, ok := rt.hosts.Get(reg.HostID)
		return !ok
	}, 10*time.Second, 50*time.Millisecond, "the host should be removed from the manager on disconnect")

	// An ungraceful disconnect leaves the provider registration to the health deadline, so the host is still eligible for placement
	_, err = prov.LookupActor(t.Context(), ref.NewActorRef("T", "x"), components.LookupActorOpts{})
	require.NoError(t, err, "an ungraceful disconnect must not unregister the host from the provider")
}

func TestServeSessionUnregistersDrainedHostFromProvider(t *testing.T) {
	rt, prov, addr := runRuntimeServer(t)

	session := dialRuntime(t, t.Context(), addr)
	reg := registerOnSession(t, t.Context(), session)
	require.NotEmpty(t, reg.HostID)

	// A graceful UnregisterHost marks the host draining without removing it yet
	unregisterOnSession(t, t.Context(), session, reg.HostID, reg.SessionID)

	// Closing the session after unregistering signals the host is completely done
	err := session.CloseWithError(0, "")
	require.NoError(t, err)

	// serveSession's teardown removes the host from the manager
	require.Eventually(t, func() bool {
		_, ok := rt.hosts.Get(reg.HostID)
		return !ok
	}, 10*time.Second, 50*time.Millisecond, "the host should be removed from the manager on disconnect")

	// Because the host drained gracefully, its session closing unregisters it from the provider, so no host is left to place "T" actors
	require.Eventually(t, func() bool {
		_, rErr := prov.LookupActor(t.Context(), ref.NewActorRef("T", "x"), components.LookupActorOpts{})
		return errors.Is(rErr, components.ErrNoHost)
	}, 10*time.Second, 50*time.Millisecond, "a gracefully drained host should be unregistered from the provider once its session closes")
}

func TestRuntimeRunWaitsForSessionTeardown(t *testing.T) {
	// Wrap a real provider so graceful session cleanup can be paused inside UnregisterHost
	base, err := standalone.NewStandaloneMemory(slog.New(slog.DiscardHandler), standalone.StandaloneMemoryOptions{}, components.ProviderConfig{
		HostHealthCheckDeadline:   20 * time.Second,
		AlarmsLeaseDuration:       20 * time.Second,
		AlarmsFetchAheadInterval:  2500 * time.Millisecond,
		AlarmsFetchAheadBatchSize: 25,
	})
	require.NoError(t, err)
	prov := &blockingUnregisterProvider{
		ActorProvider: base,
		started:       make(chan struct{}),
		release:       make(chan struct{}),
	}

	// Start a runtime whose alarm loop stays idle while this test exercises shutdown
	addr := freeUDPAddr(t)
	rt, err := NewRuntime(prov, append([]RuntimeOption{WithBind(addr), WithAlarmsPollInterval(time.Hour), WithForceLegacyCrypto(true)}, baseRuntimeOpts()...)...)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(t.Context())
	runErrC := make(chan error, 1)
	go func() {
		runErrC <- rt.Run(runCtx)
	}()

	// Send an explicit UnregisterHost on its own stream so the handler blocks inside UnregisterHost while the runtime shuts down
	session := dialRuntime(t, t.Context(), addr)
	reg := registerOnSession(t, t.Context(), session)
	stream, err := session.OpenStreamSync(t.Context())
	require.NoError(t, err)
	defer stream.Close()
	unregReq, err := protocol.NewRequest(protocol.KindUnregisterHost, protocol.UnregisterHostRequest{})
	require.NoError(t, err)
	unregReq.HostID = reg.HostID
	unregReq.SessionID = reg.SessionID
	err = protocol.WriteMessage(stream, unregReq)
	require.NoError(t, err)
	select {
	case <-prov.started:
	case <-time.After(10 * time.Second):
		t.Fatal("unregister handler did not reach the provider")
	}

	// Canceling the runtime must not return while the session's stream handler still owns provider work
	cancel()
	select {
	case err = <-runErrC:
		t.Fatalf("runtime returned before session teardown completed: %v", err)
	case <-time.After(250 * time.Millisecond):
	}

	// Releasing provider cleanup allows the tracked stream handler and session to finish and Runtime.Run to return
	close(prov.release)
	select {
	case err = <-runErrC:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("runtime did not return after session teardown completed")
	}
}

func TestServeSessionRejectsNonRegistrationFirstMessage(t *testing.T) {
	rt, _, addr := runRuntimeServer(t)

	session := dialRuntime(t, t.Context(), addr)

	// The first stream of a session must carry the registration handshake, anything else fails it
	stream, err := session.OpenStreamSync(t.Context())
	require.NoError(t, err)
	req, err := protocol.NewRequest(protocol.KindHealthCheck, protocol.HealthCheckRequest{})
	require.NoError(t, err)
	resp, err := protocol.RoundTrip(t.Context(), stream, req)
	_ = stream.Close()

	// The runtime replies with a bad-request error and waits for the stream to close before tearing down the session
	require.NoError(t, err)
	perr, isErr := resp.AsError()
	require.True(t, isErr)
	assert.Equal(t, protocol.ErrCodeBadRequest, perr.Code)

	// No host was ever registered, and serveSession closes the session after the failed handshake
	assert.Zero(t, rt.hosts.Count(), "a failed handshake must not register a host")
	require.Eventually(t, func() bool {
		select {
		case <-session.Context().Done():
			return true
		default:
			return false
		}
	}, 10*time.Second, 50*time.Millisecond, "the runtime should close a session whose first message is not a registration")
}

func TestHandleHostDisconnectMidDrainKeepsRegistration(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.0.0.21:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewActorRef("T", "a1")
	_, err := prov.LookupActor(t.Context(), aref, components.LookupActorOpts{})
	require.NoError(t, err)

	// A session closing while the host is mid-drain (such as during a runtime rolling restart) must not cascade-delete active placements before KindUnregisterHost
	c.setDraining()
	rt.handleHostDisconnect(c)

	_, ok := rt.hosts.Get(c.hostID)
	assert.False(t, ok)
	_, err = prov.LookupActor(t.Context(), aref, components.LookupActorOpts{ActiveOnly: true})
	require.NoError(t, err, "a session closing mid-drain must leave active actor placements intact")
}

func TestHandleHostDisconnectUngracefulKeepsRegistration(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.0.0.22:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewActorRef("T", "a1")
	_, err := prov.LookupActor(t.Context(), aref, components.LookupActorOpts{})
	require.NoError(t, err)

	// An ungraceful disconnect (the host never drained) leaves the provider record to the health deadline, since the host may reconnect and reattach
	rt.handleHostDisconnect(c)

	// The host is still removed from the in-memory manager, but its provider registration and active actor survive
	_, ok := rt.hosts.Get(c.hostID)
	assert.False(t, ok, "the host is removed from the in-memory manager")
	_, err = prov.LookupActor(t.Context(), aref, components.LookupActorOpts{
		ActiveOnly: true,
	})
	require.NoError(t, err, "an ungraceful disconnect must not unregister the host from the provider")
}

func TestHandleHostDisconnectIgnoresSupersededSession(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.0.0.23:1", protocol.ActorHostType{ActorType: "T"})

	// A newer session for the same host supersedes the original, so the original conn (session s1) is now stale
	newer := &hostConn{
		hostID:    c.hostID,
		sessionID: "s2",
		address:   c.address,
	}
	newer.actorTypes.Store(c.actorTypes.Load())
	rt.hosts.Register(newer)

	aref := ref.NewActorRef("T", "a1")
	_, err := prov.LookupActor(t.Context(), aref, components.LookupActorOpts{})
	require.NoError(t, err)

	// Even though the stale conn was draining, tearing it down must not evict the newer session or touch the provider
	c.setDraining()
	rt.handleHostDisconnect(c)

	// The newer session is still tracked
	got, ok := rt.hosts.Get(c.hostID)
	require.True(t, ok, "the newer session must remain tracked")
	assert.Equal(t, "s2", got.sessionID)

	// The provider registration is untouched, since the stale teardown did not own the current session
	_, err = prov.LookupActor(t.Context(), aref, components.LookupActorOpts{
		ActiveOnly: true,
	})
	require.NoError(t, err, "a superseded session's teardown must not unregister the host")
}

func TestHandleHostDisconnectLeavesRegistrationOwnedByAnotherReplica(t *testing.T) {
	rt, prov := newTestRuntime(t)
	c := connectTestHost(t, rt, prov, "10.0.0.24:1", protocol.ActorHostType{ActorType: "T"})

	aref := ref.NewActorRef("T", "a1")
	_, err := prov.LookupActor(t.Context(), aref, components.LookupActorOpts{})
	require.NoError(t, err)

	// The host reattaches through another replica, which this replica's host manager never learns about
	res, err := prov.RegisterHost(t.Context(), components.RegisterHostReq{
		Address:        c.address,
		ActorTypes:     []components.ActorHostType{{ActorType: "T", IdleTimeout: time.Minute}},
		ExistingHostID: c.hostID,
		SessionID:      "other-replica-session",
	})
	require.NoError(t, err)
	require.True(t, res.Reattached)

	// Tearing down the stale draining session on this replica must not unregister the host that now lives on the other replica
	c.setDraining()
	rt.handleHostDisconnect(c)

	_, ok := rt.hosts.Get(c.hostID)
	assert.False(t, ok, "the stale session is removed from this replica's host manager")
	_, err = prov.LookupActor(t.Context(), aref, components.LookupActorOpts{ActiveOnly: true})
	require.NoError(t, err, "a registration owned by another session must survive the stale teardown")
}

func TestPSKBootstrapRejectsInvalidNonceAndWithholdsServerProof(t *testing.T) {
	_, _, addr := runRuntimeServer(t)

	t.Run("rejects wrong-size client nonce", func(t *testing.T) {
		session := dialRuntime(t, t.Context(), addr)
		stream, err := session.OpenStreamSync(t.Context())
		require.NoError(t, err)
		defer stream.Close()

		begin, err := newV1Request(protocol.KindRegisterHostAuth, protocol.RegisterAuthBeginRequest{
			Method:      bootstrapauth.MethodPSK,
			ClientNonce: []byte("too-short"),
		})
		require.NoError(t, err)

		resp, err := protocol.RoundTrip(t.Context(), stream, begin)
		require.NoError(t, err)
		perr, isErr := resp.AsError()
		require.True(t, isErr)
		assert.Equal(t, protocol.ErrCodeBadRequest, perr.Code)
	})

	t.Run("withholds server proof when client proof fails", func(t *testing.T) {
		session := dialRuntime(t, t.Context(), addr)
		stream, err := session.OpenStreamSync(t.Context())
		require.NoError(t, err)
		defer stream.Close()

		clientNonce, err := bootstrapauth.Nonce()
		require.NoError(t, err)
		begin, err := newV1Request(protocol.KindRegisterHostAuth, protocol.RegisterAuthBeginRequest{
			Method:      bootstrapauth.MethodPSK,
			ClientNonce: clientNonce,
		})
		require.NoError(t, err)

		// The pre-authentication challenge carries only the server nonce
		challengeEnv, err := protocol.RoundTrip(t.Context(), stream, begin)
		require.NoError(t, err)
		_, isErr := challengeEnv.AsError()
		require.False(t, isErr)
		var rawChallenge map[string]any
		err = challengeEnv.DecodePayload(&rawChallenge)
		require.NoError(t, err)
		assert.NotContains(t, rawChallenge, "sproof")

		// A registration with a wrong PSK proof receives an unauthorized error with no server proof
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		req, err := newV1Request(protocol.KindRegisterHost, protocol.RegisterHostRequest{
			Address:        "10.9.0.99:1",
			ActorTypes:     []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
			Auth:           protocol.RegisterAuth{Method: bootstrapauth.MethodPSK, Proof: []byte("forged-proof")},
			WorkloadPubKey: pub,
		})
		require.NoError(t, err)

		resp, err := protocol.RoundTrip(t.Context(), stream, req)
		require.NoError(t, err)
		perr, isErr := resp.AsError()
		require.True(t, isErr)
		assert.Equal(t, protocol.ErrCodeUnauthorized, perr.Code)
	})
}

func TestPreAuthRegistrationGuards(t *testing.T) {
	rt, _, addr := runRuntimeServer(t, withRegistrationTimeout(120*time.Millisecond))

	t.Run("evicts idle WebTransport session that never opens a stream", func(t *testing.T) {
		session := dialRuntime(t, t.Context(), addr)

		select {
		case <-session.Context().Done():
		case <-time.After(3 * time.Second):
			t.Fatal("idle session without stream 0 was not closed after registration timeout")
		}
	})

	t.Run("rejects oversized pre-auth frame header without allocating MaxMessageSize", func(t *testing.T) {
		session := dialRuntime(t, t.Context(), addr)
		stream, err := session.OpenStreamSync(t.Context())
		require.NoError(t, err)
		defer stream.Close()

		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], protocol.MaxHandshakeMessageSize+1)
		_, err = stream.Write(hdr[:])
		require.NoError(t, err)

		select {
		case <-session.Context().Done():
		case <-time.After(3 * time.Second):
			t.Fatal("session sending oversized pre-auth frame header was not closed")
		}
	})

	t.Run("per-IP spam sheds unauthenticated floods while allowing mTLS reconnects and evicting oldest stalled slots", func(t *testing.T) {
		// Bootstrap a legitimate host first so it holds a valid cluster-CA mTLS certificate
		bootSession := dialRuntime(t, t.Context(), addr)
		reg, priv := registerOnSessionWithKey(t, t.Context(), bootSession)
		_ = bootSession.CloseWithError(0, "")
		leaf, err := x509.ParseCertificate(reg.WorkloadCertDER)
		require.NoError(t, err)
		mtlsCert := tls.Certificate{
			Certificate: [][]byte{reg.WorkloadCertDER},
			PrivateKey:  priv,
			Leaf:        leaf,
		}

		// Saturate 127.0.0.1's per-IP unauthenticated handshake budget
		releases := make([]func(), 0, defaultMaxUnauthHandshakesPerIP)
		for range defaultMaxUnauthHandshakesPerIP {
			_, rel, admitted := rt.unauthLimiter.admit("127.0.0.1:40000")
			require.True(t, admitted)
			releases = append(releases, rel)
		}
		defer func() {
			for _, rel := range releases {
				rel()
			}
		}()

		// Another unauthenticated upgrade from the spamming IP is shed with 503
		dialer := wt.NewDialer(&tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true, //nolint:gosec
		})
		defer func() {
			_ = dialer.Close()
		}()
		rsp, _, dialErr := dialer.Dial(t.Context(), "https://"+addr+protocol.RuntimeConnectPath, nil)
		if rsp != nil && rsp.Body != nil {
			defer rsp.Body.Close()
		}
		require.Error(t, dialErr)
		if rsp != nil {
			assert.Equal(t, http.StatusServiceUnavailable, rsp.StatusCode)
		}

		// A legitimate mTLS-reconnecting host from the exact same IP bypasses the unauthenticated limiter completely
		mtlsSession := dialRuntimeWithTLS(t, t.Context(), addr, &tls.Config{
			MinVersion:         tls.VersionTLS13,
			NextProtos:         []string{http3.NextProtoH3},
			Certificates:       []tls.Certificate{mtlsCert},
			InsecureSkipVerify: true, //nolint:gosec
		})
		defer func() {
			_ = mtlsSession.CloseWithError(0, "")
		}()
		pub, ok := priv.Public().(ed25519.PublicKey)
		require.True(t, ok)
		reconn := reconnectOnSession(t, t.Context(), mtlsSession, reg.HostID, pub)
		assert.Equal(t, reg.HostID, reconn.HostID)
		assert.True(t, reconn.Reattached)

		// When distinct source IPs fill the global unauthenticated cap, a new IP evicts the oldest stalled entry instead of starving
		lim := newUnauthHandshakeLimiter(2, 2)
		var firstEvicted bool
		attach1, rel1, ok1 := lim.admit("198.51.100.1:1000")
		require.True(t, ok1)
		attach1(func() { firstEvicted = true })
		defer rel1()

		var secondEvicted bool
		attach2, rel2, ok2 := lim.admit("198.51.100.2:1000")
		require.True(t, ok2)
		attach2(func() { secondEvicted = true })
		defer rel2()

		_, rel3, ok3 := lim.admit("198.51.100.3:1000")
		require.True(t, ok3)
		defer rel3()

		assert.True(t, firstEvicted)
		assert.False(t, secondEvicted)
	})
}
