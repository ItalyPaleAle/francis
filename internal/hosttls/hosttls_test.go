package hosttls

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
)

func TestPeerServerTLSConfigDisablesSessionTicketsAndEnforcesRootRotation(t *testing.T) {
	oldCA, err := ca.DeriveCA([]byte("0123456789abcdef0123456789abcdef-old"))
	require.NoError(t, err)
	newCA, err := ca.DeriveCA([]byte("0123456789abcdef0123456789abcdef-new"))
	require.NoError(t, err)

	srvPub, srvPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	srvDER, err := newCA.IssueWorkloadCert(ca.HostURI("server-host"), srvPub, time.Hour)
	require.NoError(t, err)
	srvLeaf, err := x509.ParseCertificate(srvDER)
	require.NoError(t, err)

	cliPub, cliPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	cliOldDER, err := oldCA.IssueWorkloadCert(ca.HostURI("client-host"), cliPub, time.Hour)
	require.NoError(t, err)
	cliLeaf, err := x509.ParseCertificate(cliOldDER)
	require.NoError(t, err)

	bothPool := ca.NewCertPool([]*ca.CA{newCA, oldCA})
	srvHolder := certholder.New(&tls.Certificate{
		Certificate: [][]byte{srvDER},
		PrivateKey:  srvPriv,
		Leaf:        srvLeaf,
	}, bothPool)
	cliHolder := certholder.New(&tls.Certificate{
		Certificate: [][]byte{cliOldDER},
		PrivateKey:  cliPriv,
		Leaf:        cliLeaf,
	}, bothPool)

	srvCfg := PeerServerTLSConfig(srvHolder)
	assert.True(t, srvCfg.SessionTicketsDisabled)

	cliCfg := PeerClientTLSConfig(cliHolder)
	cliCfg.ClientSessionCache = tls.NewLRUClientSessionCache(16)
	cliCfg.NextProtos = nil

	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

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
			}(conn)
		}
	}()

	// First connection succeeds while oldCA is still in the server's trust bundle
	c1, err := tls.Dial("tcp", ln.Addr().String(), cliCfg)
	require.NoError(t, err)
	_ = c1.Close()

	// Remove oldCA from the server's trust bundle; even with ClientSessionCache enabled, resumption cannot bypass VerifyPeerCertificate
	srvHolder.SetRoots(ca.NewCertPool([]*ca.CA{newCA}))

	c2, err := tls.Dial("tcp", ln.Addr().String(), cliCfg)
	if err == nil {
		_, err = c2.Read(make([]byte, 1))
		_ = c2.Close()
	}
	require.Error(t, err)
}
