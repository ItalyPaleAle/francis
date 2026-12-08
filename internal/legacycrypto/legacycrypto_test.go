package legacycrypto

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/internal/tls/ca"
)

// goldenPSK is the PSK used to generate the golden Ed25519 root certificate fixture
var goldenPSK = []byte("francis-golden-fixture-psk-0123456789")

func TestDeriveEd25519CAGolden(t *testing.T) {
	root, err := DeriveEd25519CA(goldenPSK)
	require.NoError(t, err)

	// Derived root must remain byte-identical across releases so existing pins stay valid
	golden, err := os.ReadFile("testdata/ed25519-root.pem")
	require.NoError(t, err)
	assert.Equal(t, string(golden), string(root.CertPEM()))
	assert.Equal(t, ca.AlgorithmEd25519, root.Algorithm())
	assert.Equal(t, "Francis CA", root.Certificate().Subject.CommonName)

	// Different PSKs yield different roots
	other, err := DeriveEd25519CA([]byte("a-totally-different-psk-value-xyzzy"))
	require.NoError(t, err)
	assert.NotEqual(t, root.CertPEM(), other.CertPEM())

	// Short PSKs are rejected
	_, err = DeriveEd25519CA([]byte("short"))
	require.Error(t, err)
}

func TestEd25519RootsAreIndependentOfMLDSA(t *testing.T) {
	ed, err := DeriveEd25519CA(goldenPSK)
	require.NoError(t, err)
	pq, err := ca.DeriveMLDSA87CA(goldenPSK)
	require.NoError(t, err)

	// A leaf from one root doesn't chain to the other
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	der, err := ed.IssueWorkloadCert(ca.HostURI("host-1"), pub, time.Hour)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	_, err = leaf.Verify(x509.VerifyOptions{Roots: ca.NewCertPool([]*ca.CA{pq}), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.Error(t, err)
	_, err = leaf.Verify(x509.VerifyOptions{Roots: ca.NewCertPool([]*ca.CA{ed}), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.NoError(t, err)
}

func TestJWTChannelBindingV1(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	cb := []byte("exporter-francis-bootstrap-v1-session-a")
	sampleJWT := "header.payload.signature"

	proof := SignJWTChannelBindingV1(priv, cb, sampleJWT)
	assert.True(t, VerifyJWTChannelBindingV1(pub, cb, sampleJWT, proof))

	// Replaying the proof onto another TLS session, with another token, or under another public key fails
	assert.False(t, VerifyJWTChannelBindingV1(pub, []byte("exporter-francis-bootstrap-v1-session-b"), sampleJWT, proof))
	assert.False(t, VerifyJWTChannelBindingV1(pub, cb, sampleJWT+"x", proof))

	otherPub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	assert.False(t, VerifyJWTChannelBindingV1(otherPub, cb, sampleJWT, proof))
	assert.False(t, VerifyJWTChannelBindingV1(pub, nil, sampleJWT, proof))
	assert.False(t, VerifyJWTChannelBindingV1(pub[:10], cb, sampleJWT, proof))
	assert.False(t, VerifyJWTChannelBindingV1(pub, cb, sampleJWT, proof[:10]))
}

func TestJWTChannelBindingV1WireFormat(t *testing.T) {
	// Verify that the v1 transcript layout stays compatible with v1 peers
	seed := make([]byte, ed25519.SeedSize)
	priv := ed25519.NewKeyFromSeed(seed)
	pub, ok := priv.Public().(ed25519.PublicKey)
	require.True(t, ok)

	// Each field is a big-endian uint32 length followed by its bytes: the domain, the channel binding, and the token
	cb := []byte("cb")
	token := "tok"
	manual := make([]byte, 0, 4+24+4+len(cb)+4+len(token))
	manual = append(manual, 0, 0, 0, 24)
	manual = append(manual, "francis-bootstrap-jwt-v1"...)
	manual = append(manual, 0, 0, 0, 2)
	manual = append(manual, cb...)
	manual = append(manual, 0, 0, 0, 3)
	manual = append(manual, token...)
	assert.True(t, VerifyJWTChannelBindingV1(pub, cb, token, ed25519.Sign(priv, manual)))
}
