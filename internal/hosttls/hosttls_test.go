package hosttls

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/legacycrypto"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
)

// issueHolder issues a host certificate from signer and returns a holder seeded with it and the pool
func issueHolder(t *testing.T, signer *ca.CA, hostID string, pool *x509.CertPool) *certholder.Holder {
	t.Helper()

	priv, err := ca.GenerateKey(signer.Algorithm())
	require.NoError(t, err)
	der, err := signer.IssueWorkloadCert(ca.HostURI(hostID), priv.Public(), time.Hour)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	return certholder.New(&tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}, pool)
}

// serveTLS accepts TLS connections on a loopback listener and completes their handshakes until the test ends
func serveTLS(t *testing.T, cfg *tls.Config) string {
	t.Helper()

	ln, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				tlsConn, ok := c.(*tls.Conn)
				if !ok {
					return
				}
				_ = tlsConn.Handshake()
				_, _ = tlsConn.Write([]byte{1})
			}(conn)
		}
	}()

	return ln.Addr().String()
}

// dial connects to addr and reads one byte, so a handshake the server rejected surfaces as an error
func dial(addr string, cfg *tls.Config) (tls.ConnectionState, error) {
	c, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		return tls.ConnectionState{}, err
	}
	defer func() { _ = c.Close() }()

	_, err = c.Read(make([]byte, 1))
	return c.ConnectionState(), err
}

// floorAt returns a floor raised to the given level
func floorAt(level components.FeatureLevel) *featurelevel.Floor {
	f := featurelevel.NewFloor()
	f.Observe(level)
	return f
}

func TestPeerServerTLSConfigDisablesSessionTicketsAndEnforcesRootRotation(t *testing.T) {
	oldCA, err := ca.DeriveMLDSA87CA([]byte("0123456789abcdef0123456789abcdef-old"))
	require.NoError(t, err)
	newCA, err := ca.DeriveMLDSA87CA([]byte("0123456789abcdef0123456789abcdef-new"))
	require.NoError(t, err)

	bothPool := ca.NewCertPool([]*ca.CA{newCA, oldCA})
	srvHolder := issueHolder(t, newCA, "server-host", bothPool)
	cliHolder := issueHolder(t, oldCA, "client-host", bothPool)
	floor := featurelevel.NewFloor()

	srvCfg := PeerServerTLSConfig(srvHolder, floor)
	assert.True(t, srvCfg.SessionTicketsDisabled)

	cliCfg := PeerClientTLSConfig(cliHolder, floor)
	cliCfg.ClientSessionCache = tls.NewLRUClientSessionCache(16)
	cliCfg.NextProtos = nil

	addr := serveTLS(t, srvCfg)

	// First connection succeeds while oldCA is still in the server's trust bundle
	_, err = dial(addr, cliCfg)
	require.NoError(t, err)

	// Remove oldCA from the server's trust bundle; even with ClientSessionCache enabled, resumption cannot bypass VerifyConnection
	srvHolder.SetRoots(ca.NewCertPool([]*ca.CA{newCA}))
	_, err = dial(addr, cliCfg)
	require.Error(t, err)
}

func TestInternalConfigsNeverResume(t *testing.T) {
	root, err := ca.DeriveMLDSA87CA([]byte("0123456789abcdef0123456789abcdef"))
	require.NoError(t, err)
	holder := issueHolder(t, root, "host-1", ca.NewCertPool([]*ca.CA{root}))
	floor := featurelevel.NewFloor()

	// Servers never issue tickets, and clients never cache sessions
	assert.True(t, PeerServerTLSConfig(holder, floor).SessionTicketsDisabled)
	assert.Nil(t, PeerClientTLSConfig(holder, floor).ClientSessionCache)
	assert.Nil(t, RuntimeClientTLSConfig(holder, floor).ClientSessionCache)

	// The peer checks run in VerifyConnection, which Go runs on resumed connections too
	tc := []*tls.Config{
		PeerServerTLSConfig(holder, floor),
		PeerClientTLSConfig(holder, floor),
		RuntimeClientTLSConfig(holder, floor),
	}
	for _, cfg := range tc {
		assert.NotNil(t, cfg.VerifyConnection)
		assert.Nil(t, cfg.VerifyPeerCertificate)
	}
}

func TestPeerTLSFollowsFeatureFloor(t *testing.T) {
	psk := []byte("0123456789abcdef0123456789abcdef")
	pq, err := ca.DeriveMLDSA87CA(psk)
	require.NoError(t, err)
	ed, err := legacycrypto.DeriveEd25519CA(psk)
	require.NoError(t, err)
	bothPool := ca.NewCertPool([]*ca.CA{pq, ed})

	t.Run("the baseline level keeps Go's default groups and accepts Ed25519", func(t *testing.T) {
		floor := featurelevel.NewFloor()
		addr := serveTLS(t, PeerServerTLSConfig(issueHolder(t, ed, "server", bothPool), floor))
		cli := PeerClientTLSConfig(issueHolder(t, ed, "client", bothPool), floor)
		cli.NextProtos = nil

		cs, err := dial(addr, ApplyClientPolicy(cli, floor))
		require.NoError(t, err)
		assert.Equal(t, tls.X25519MLKEM768, cs.CurveID)
	})

	t.Run("the TrustPQ level requires a hybrid group and still accepts Ed25519", func(t *testing.T) {
		floor := floorAt(featurelevels.TrustPQ())
		addr := serveTLS(t, PeerServerTLSConfig(issueHolder(t, pq, "server", bothPool), floor))
		cli := PeerClientTLSConfig(issueHolder(t, ed, "client", bothPool), floor)
		cli.NextProtos = nil

		cs, err := dial(addr, ApplyClientPolicy(cli, floor))
		require.NoError(t, err)
		assert.Contains(t, []tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024}, cs.CurveID)

		// A classical-only client is refused
		classical := cli.Clone()
		classical.CurvePreferences = []tls.CurveID{tls.X25519}
		_, err = dial(addr, classical)
		require.Error(t, err)
	})

	t.Run("the PQ level offers only SecP384r1MLKEM1024 and rejects Ed25519 peers", func(t *testing.T) {
		floor := floorAt(featurelevels.PQ())
		pqPool := ca.NewCertPool([]*ca.CA{pq})
		addr := serveTLS(t, PeerServerTLSConfig(issueHolder(t, pq, "server", pqPool), floor))

		cli := PeerClientTLSConfig(issueHolder(t, pq, "client", pqPool), floor)
		cli.NextProtos = nil
		cs, err := dial(addr, ApplyClientPolicy(cli, floor))
		require.NoError(t, err)
		assert.Equal(t, tls.SecP384r1MLKEM1024, cs.CurveID)
		assert.False(t, cs.HelloRetryRequest)

		// A client offering the other hybrid first gets a HelloRetryRequest and still lands on SecP384r1MLKEM1024
		defaults := cli.Clone()
		defaults.CurvePreferences = nil
		cs, err = dial(addr, defaults)
		require.NoError(t, err)
		assert.Equal(t, tls.SecP384r1MLKEM1024, cs.CurveID)

		// An Ed25519 client is refused even when its root is in the pool, because the floor retired the algorithm
		edCli := PeerClientTLSConfig(issueHolder(t, ed, "client", bothPool), floorAt(featurelevels.TrustPQ()))
		edCli.NextProtos = nil
		_, err = dial(addr, edCli)
		require.Error(t, err)

		// And a server that presents Ed25519 is refused by a client at the PQ level
		edAddr := serveTLS(t, PeerServerTLSConfig(issueHolder(t, ed, "server", bothPool), floorAt(featurelevels.TrustPQ())))
		strictCli := PeerClientTLSConfig(issueHolder(t, pq, "client", bothPool), floor)
		strictCli.NextProtos = nil
		_, err = dial(edAddr, ApplyClientPolicy(strictCli, floor))
		require.Error(t, err)
	})
}
