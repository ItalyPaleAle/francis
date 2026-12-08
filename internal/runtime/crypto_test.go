package runtime

import (
	"context"
	"crypto/mldsa"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/components/standalone"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/channelbind"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/wt"
	"github.com/italypaleale/francis/protocol"
)

// pskRegisterAt runs the PSK bootstrap at the given protocol version with the given workload key encoding, returning the response or the runtime's structured error
func pskRegisterAt(t *testing.T, ctx context.Context, session *webtransport.Session, version uint16, wlpub []byte, level int) (protocol.RegisterHostResponse, *protocol.Error) {
	t.Helper()

	stream, err := session.OpenStreamSync(ctx)
	require.NoError(t, err)
	defer stream.Close()

	psk, err := bootstrapauth.NewPSK(testHostPSK)
	require.NoError(t, err)
	cb, err := channelbind.Export(session)
	require.NoError(t, err)
	clientNonce, err := bootstrapauth.Nonce()
	require.NoError(t, err)

	begin, err := protocol.NewRequest(protocol.KindRegisterHostAuth, protocol.RegisterAuthBeginRequest{Method: bootstrapauth.MethodPSK, ClientNonce: clientNonce})
	require.NoError(t, err)
	begin.ProtocolVersion = version
	challengeEnv, err := protocol.RoundTrip(ctx, stream, begin)
	require.NoError(t, err)
	perr, isErr := challengeEnv.AsError()
	if isErr {
		return protocol.RegisterHostResponse{}, perr
	}
	var challenge protocol.RegisterAuthChallengeResponse
	err = challengeEnv.DecodePayload(&challenge)
	require.NoError(t, err)

	req, err := protocol.NewRequest(protocol.KindRegisterHost, protocol.RegisterHostRequest{
		Address:        "10.9.0.1:1",
		ActorTypes:     []protocol.ActorHostType{{ActorType: "T", IdleTimeoutMs: 60000}},
		Auth:           protocol.RegisterAuth{Method: bootstrapauth.MethodPSK, Proof: psk.ClientProof(cb, clientNonce, challenge.ServerNonce)},
		WorkloadPubKey: wlpub,
		FeatureLevel:   level,
	})
	require.NoError(t, err)
	req.ProtocolVersion = version

	resp, err := protocol.RoundTrip(ctx, stream, req)
	require.NoError(t, err)
	perr, isErr = resp.AsError()
	if isErr {
		return protocol.RegisterHostResponse{}, perr
	}

	var out protocol.RegisterHostResponse
	err = resp.DecodePayload(&out)
	require.NoError(t, err)
	require.True(t, psk.VerifyServerProof(cb, clientNonce, challenge.ServerNonce, out.ServerProof))
	return out, nil
}

// newSPKIKey returns an ML-DSA-87 key and its DER SubjectPublicKeyInfo encoding
func newSPKIKey(t *testing.T) (*mldsa.PrivateKey, []byte) {
	t.Helper()
	priv, err := mldsa.GenerateKey(mldsa.MLDSA87())
	require.NoError(t, err)
	spki, err := ca.MarshalWorkloadKey(priv.PublicKey())
	require.NoError(t, err)
	return priv, spki
}

func TestNewClusterSwitchesToMLDSA87(t *testing.T) {
	rt, prov, addr := runRuntimeServer(t, WithForceLegacyCrypto(false))

	// With no member at a lower level, a new runtime raises the floor to the PQ level on its own before serving
	session := dialRuntime(t, t.Context(), addr)
	assert.Equal(t, featurelevels.PQ(), rt.floor.Get())
	runtimeAlg, ok := cryptopolicy.PeerAlgorithm(session.SessionState().ConnectionState.TLS)
	require.True(t, ok)
	assert.Equal(t, ca.AlgorithmMLDSA87, runtimeAlg)
	assert.Equal(t, tls.SecP384r1MLKEM1024, session.SessionState().ConnectionState.TLS.CurveID)

	runtimes, err := prov.ListRuntimes(t.Context())
	require.NoError(t, err)
	require.Len(t, runtimes, 1)
	assert.Equal(t, featurelevels.PQ(), runtimes[0].FeatureLevel)
	assert.Empty(t, peerAddress(runtimes[0].Address), "a replica without the management API advertises no peer address")

	t.Run("bootstraps a host with protocol v2", func(t *testing.T) {
		_, spki := newSPKIKey(t)
		out, perr := pskRegisterAt(t, t.Context(), dialRuntime(t, t.Context(), addr), protocol.ProtocolVersionV2, spki, int(featurelevels.PQ()))
		require.Nil(t, perr)
		assert.Equal(t, protocol.ProtocolVersionV2, out.ProtocolVersion)
		assert.Equal(t, int(featurelevels.PQ()), out.FeatureFloor)
		assert.True(t, out.RetireLegacy)
		assert.Empty(t, out.LegacyCABundlePEM)

		// The certificate is ML-DSA-87 and chains to the ML-DSA-87 roots in the main bundle
		leaf, err := x509.ParseCertificate(out.WorkloadCertDER)
		require.NoError(t, err)
		alg, err := ca.CertAlgorithm(leaf)
		require.NoError(t, err)
		assert.Equal(t, ca.AlgorithmMLDSA87, alg)
		pool, err := ca.PoolFromPEM(out.CABundlePEM)
		require.NoError(t, err)
		_, err = leaf.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
		require.NoError(t, err)

		hosts, err := prov.ListHosts(t.Context())
		require.NoError(t, err)
		require.Len(t, hosts, 1)
		assert.Equal(t, featurelevels.PQ(), hosts[0].FeatureLevel)
	})

	t.Run("refuses protocol v1 once Ed25519 is retired", func(t *testing.T) {
		_, perr := pskRegisterAt(t, t.Context(), dialRuntime(t, t.Context(), addr), protocol.ProtocolVersionV1, make([]byte, 32), int(featurelevels.TrustPQ()))
		require.NotNil(t, perr)
		assert.Equal(t, protocol.ErrCodeProtocolVersion, perr.Code)
	})

	t.Run("refuses a v2 registration with a v1 key", func(t *testing.T) {
		_, perr := pskRegisterAt(t, t.Context(), dialRuntime(t, t.Context(), addr), protocol.ProtocolVersionV2, make([]byte, 32), int(featurelevels.PQ()))
		require.NotNil(t, perr)
		assert.Equal(t, protocol.ErrCodeBadRequest, perr.Code)
	})

	t.Run("refuses classical-only key exchange", func(t *testing.T) {
		classical := &tls.Config{
			MinVersion:         tls.VersionTLS13,
			NextProtos:         []string{http3.NextProtoH3},
			CurvePreferences:   []tls.CurveID{tls.X25519},
			InsecureSkipVerify: true, //nolint:gosec // G402: the test checks the runtime's group policy, not its certificate
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		dialer := wt.NewDialer(classical)
		defer func() { _ = dialer.Close() }()
		_, _, err := dialer.Dial(ctx, "https://"+addr+protocol.RuntimeConnectPath, nil) //nolint:bodyclose
		require.Error(t, err)
	})
}

func TestForceLegacyCryptoRuntime(t *testing.T) {
	t.Run("holds the floor at the baseline and accepts v1 hosts", func(t *testing.T) {
		rt, prov, addr := runRuntimeServer(t, WithForceLegacyCrypto(true))
		session := dialRuntime(t, t.Context(), addr)
		runtimeAlg, ok := cryptopolicy.PeerAlgorithm(session.SessionState().ConnectionState.TLS)
		require.True(t, ok)
		assert.Equal(t, ca.AlgorithmEd25519, runtimeAlg)
		assert.Equal(t, components.FeatureLevel(0), rt.floor.Get())

		// A v1 host is admitted and receives the ML-DSA-87 roots beside the Ed25519 ones
		out := registerOnSession(t, t.Context(), session)
		assert.Equal(t, protocol.ProtocolVersionV1, out.ProtocolVersion)
		assert.NotEmpty(t, out.PQCABundlePEM)
		assert.Equal(t, 0, out.FeatureFloor)

		floor, err := prov.RaiseFeatureFloor(t.Context())
		require.NoError(t, err)
		assert.Equal(t, components.FeatureLevel(0), floor)
	})

	t.Run("refuses to start once the cluster switched", func(t *testing.T) {
		prov, err := standalone.NewStandaloneMemory(slog.New(slog.DiscardHandler), standalone.StandaloneMemoryOptions{}, components.ProviderConfig{
			HostHealthCheckDeadline:   20 * time.Second,
			AlarmsLeaseDuration:       20 * time.Second,
			AlarmsFetchAheadInterval:  2500 * time.Millisecond,
			AlarmsFetchAheadBatchSize: 25,
		})
		require.NoError(t, err)
		err = prov.Init(t.Context())
		require.NoError(t, err)
		_, err = prov.RegisterHost(t.Context(), components.RegisterHostReq{Address: "10.9.9.9:1", FeatureLevel: featurelevels.PQ()})
		require.NoError(t, err)

		opts := append([]RuntimeOption{WithBind(freeUDPAddr(t)), WithForceLegacyCrypto(true)}, baseRuntimeOpts()...)
		rt, err := NewRuntime(prov, opts...)
		require.NoError(t, err)

		err = rt.Run(t.Context())
		require.ErrorIs(t, err, errForceLegacyCrypto)

		// It removed its membership on the way out, so it doesn't count toward the floor
		runtimes, err := prov.ListRuntimes(t.Context())
		require.NoError(t, err)
		assert.Empty(t, runtimes)
	})
}

func TestRuntimeLevels(t *testing.T) {
	assert.Equal(t, components.FeatureLevel(0), hostFeatureLevel(0, protocol.ProtocolVersionV1))
	assert.Equal(t, featurelevels.TrustPQ(), hostFeatureLevel(int(featurelevels.TrustPQ()), protocol.ProtocolVersionV1))
	assert.Equal(t, featurelevels.TrustPQ(), hostFeatureLevel(int(featurelevels.PQ()), protocol.ProtocolVersionV1), "a v1 session presents Ed25519, so it can't be at the PQ level")
	assert.Equal(t, featurelevels.PQ(), hostFeatureLevel(int(featurelevels.PQ()), protocol.ProtocolVersionV2))
	assert.Equal(t, components.FeatureLevel(0), hostFeatureLevel(0, protocol.ProtocolVersionV2), "a host that reports no level is counted at the baseline level")
	assert.Equal(t, components.FeatureLevel(0), hostFeatureLevel(-1, protocol.ProtocolVersionV2), "a negative level is counted at the baseline level")

	// A host from a newer release keeps the level it reports, since the floor can't reach it while this runtime is live
	assert.Equal(t, featurelevels.Latest()+1, hostFeatureLevel(int(featurelevels.Latest()+1), protocol.ProtocolVersionV2))
}

func TestRuntimeRefusesFloorAboveLatest(t *testing.T) {
	// A cluster whose floor a newer release raised past the levels this one knows can't take this runtime back, since downgrades are unsupported
	prov, err := standalone.NewStandaloneMemory(slog.New(slog.DiscardHandler), standalone.StandaloneMemoryOptions{}, components.ProviderConfig{
		HostHealthCheckDeadline:   20 * time.Second,
		AlarmsLeaseDuration:       20 * time.Second,
		AlarmsFetchAheadInterval:  2500 * time.Millisecond,
		AlarmsFetchAheadBatchSize: 25,
	})
	require.NoError(t, err)
	err = prov.Init(t.Context())
	require.NoError(t, err)
	_, err = prov.RegisterHost(t.Context(), components.RegisterHostReq{Address: "10.9.9.9:1", FeatureLevel: featurelevels.Latest() + 1})
	require.NoError(t, err)

	opts := append([]RuntimeOption{WithBind(freeUDPAddr(t)), WithForceLegacyCrypto(false)}, baseRuntimeOpts()...)
	rt, err := NewRuntime(prov, opts...)
	require.NoError(t, err)

	err = rt.Run(t.Context())
	require.ErrorIs(t, err, featurelevel.ErrAboveReachable)

	// It removed its membership on the way out, so it doesn't count toward the floor
	runtimes, err := prov.ListRuntimes(t.Context())
	require.NoError(t, err)
	assert.Empty(t, runtimes)
}
