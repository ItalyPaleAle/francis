package ca

import (
	"bytes"
	"crypto"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeriveCADeterministic(t *testing.T) {
	psk := []byte("runtime-psk-abcdefghijklmnopqrstuvwxyz")

	// Deriving twice from the same PSK must produce a byte-identical certificate, since hosts pin this cert out-of-band
	a, err := DeriveMLDSA87CA(psk)
	require.NoError(t, err)
	b, err := DeriveMLDSA87CA(psk)
	require.NoError(t, err)
	assert.Equal(t, a.certDER, b.certDER)

	// A different PSK must produce a different CA
	c, err := DeriveMLDSA87CA([]byte("a-totally-different-psk-value-xyzzy"))
	require.NoError(t, err)
	assert.NotEqual(t, a.certDER, c.certDER)
}

func TestIssueWorkloadCertVerifies(t *testing.T) {
	root, err := DeriveMLDSA87CA([]byte("runtime-psk-abcdefghijklmnopqrstuvwxyz"))
	require.NoError(t, err)

	pub, err := newMLDSAPub()
	require.NoError(t, err)

	der, err := root.IssueWorkloadCert(HostURI("host-1"), pub, time.Hour)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	// The leaf must chain to the CA
	pool := NewCertPool([]*CA{root})
	_, err = leaf.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.NoError(t, err)

	// The leaf must carry the exact SPIFFE identity
	id, err := SPIFFEIDFromCert(leaf)
	require.NoError(t, err)
	assert.Equal(t, "spiffe://francis/host/host-1", id.String())
}

func TestIssueWorkloadCertTTLBounds(t *testing.T) {
	root, err := DeriveMLDSA87CA([]byte("runtime-psk-abcdefghijklmnopqrstuvwxyz"))
	require.NoError(t, err)
	pub, err := newMLDSAPub()
	require.NoError(t, err)

	// A TTL above the ceiling is rejected so a leaked leaf key cannot stay valid indefinitely
	_, err = root.IssueWorkloadCert(HostURI("host-1"), pub, maxWorkloadCertTTL+time.Hour)
	require.Error(t, err)

	// A TTL at the ceiling is accepted, since the long-lived runtime-server and local-mode certs rely on it
	_, err = root.IssueWorkloadCert(HostURI("host-1"), pub, maxWorkloadCertTTL)
	require.NoError(t, err)

	// NotAfter is widened by clockSkew on top of the TTL, mirroring NotBefore, so a verifier whose clock is slightly ahead still accepts the leaf
	der, err := root.IssueWorkloadCert(HostURI("host-1"), pub, time.Hour)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	window := leaf.NotAfter.Sub(leaf.NotBefore)
	wantMin := time.Hour + 2*clockSkew
	assert.GreaterOrEqual(t, window, wantMin)
}

func TestHostIDFromCert(t *testing.T) {
	root, err := DeriveMLDSA87CA([]byte("runtime-psk-abcdefghijklmnopqrstuvwxyz"))
	require.NoError(t, err)
	pub, err := newMLDSAPub()
	require.NoError(t, err)

	// A host certificate yields its host ID
	hostDER, err := root.IssueWorkloadCert(HostURI("host-1"), pub, time.Hour)
	require.NoError(t, err)
	hostLeaf, err := x509.ParseCertificate(hostDER)
	require.NoError(t, err)
	got, err := HostIDFromCert(hostLeaf)
	require.NoError(t, err)
	assert.Equal(t, "host-1", got)

	// A runtime certificate is not a host identity and must be rejected
	runtimeDER, err := root.IssueWorkloadCert(RuntimeURI("runtime-1"), pub, time.Hour)
	require.NoError(t, err)
	runtimeLeaf, err := x509.ParseCertificate(runtimeDER)
	require.NoError(t, err)
	_, err = HostIDFromCert(runtimeLeaf)
	require.Error(t, err)
}

func TestVerifyPeerSPIFFE(t *testing.T) {
	root, err := DeriveMLDSA87CA([]byte("runtime-psk-abcdefghijklmnopqrstuvwxyz"))
	require.NoError(t, err)
	pub, err := newMLDSAPub()
	require.NoError(t, err)
	der, err := root.IssueWorkloadCert(HostURI("host-1"), pub, time.Hour)
	require.NoError(t, err)

	pool := NewCertPool([]*CA{root})
	roots := func() *x509.CertPool { return pool }

	// Accept when the namespace matches and no specific peer is pinned
	verify := VerifyPeerSPIFFE(roots, HostPrefix, nil)
	err = verify([][]byte{der}, nil)
	require.NoError(t, err)

	// Accept when pinned to the matching host ID
	verifyPinned := VerifyPeerSPIFFE(roots, HostPrefix, func() string { return "host-1" })
	err = verifyPinned([][]byte{der}, nil)
	require.NoError(t, err)

	// Reject when pinned to a different host ID
	verifyWrong := VerifyPeerSPIFFE(roots, HostPrefix, func() string { return "host-2" })
	err = verifyWrong([][]byte{der}, nil)
	require.Error(t, err)

	// Reject a runtime-namespaced identity when a host is expected
	verifyNs := VerifyPeerSPIFFE(roots, RuntimePrefix, nil)
	err = verifyNs([][]byte{der}, nil)
	require.Error(t, err)

	// Reject a cert signed by an untrusted CA
	other, err := DeriveMLDSA87CA([]byte("a-totally-different-psk-value-xyzzy"))
	require.NoError(t, err)
	otherDER, err := other.IssueWorkloadCert(HostURI("host-1"), pub, time.Hour)
	require.NoError(t, err)
	err = verify([][]byte{otherDER}, nil)
	require.Error(t, err)
}

func TestSPIFFEURIValidation(t *testing.T) {
	root, err := DeriveMLDSA87CA([]byte("runtime-psk-abcdefghijklmnopqrstuvwxyz"))
	require.NoError(t, err)
	pub, err := newMLDSAPub()
	require.NoError(t, err)

	// Reject multi-segment or empty IDs during issuance
	for _, bad := range []string{"", "a/b", "host/extra"} {
		_, err = root.IssueWorkloadCert(HostURI(bad), pub, time.Hour)
		require.Error(t, err, "expected HostURI(%q) to be rejected", bad)

		_, err = root.IssueWorkloadCert(RuntimeURI(bad), pub, time.Hour)
		require.Error(t, err, "expected RuntimeURI(%q) to be rejected", bad)
	}

	// Verify SPIFFEIDFromCert rejects wrong trust domains, query strings, fragments, and multi-segment paths
	validDER, err := root.IssueWorkloadCert(HostURI("host-1"), pub, time.Hour)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(validDER)
	require.NoError(t, err)

	leaf.URIs[0].Host = "evil-domain"
	_, err = SPIFFEIDFromCert(leaf)
	require.Error(t, err)

	leaf.URIs[0].Host = TrustDomain
	leaf.URIs[0].RawQuery = "x=1"
	_, err = SPIFFEIDFromCert(leaf)
	require.Error(t, err)

	leaf.URIs[0].RawQuery = ""
	leaf.URIs[0].Path = "/host/a/b"
	_, err = SPIFFEIDFromCert(leaf)
	require.Error(t, err)
}

// newMLDSAPub returns the public half of a fresh ML-DSA-87 key
func newMLDSAPub() (crypto.PublicKey, error) {
	k, err := mldsa.GenerateKey(mldsa.MLDSA87())
	if err != nil {
		return nil, err
	}
	return k.Public(), nil
}

// goldenPSK is the PSK of the golden root fixtures, which pin the derivation to exact bytes across releases and supported Go builds
var goldenPSK = []byte("francis-golden-fixture-psk-0123456789")

func TestFingerprint(t *testing.T) {
	root, err := DeriveMLDSA87CA(goldenPSK)
	require.NoError(t, err)

	// The fingerprint is the SHA-256 of the DER certificate as uppercase hex pairs separated by colons, which is how openssl prints it
	sum := sha256.Sum256(root.Certificate().Raw)
	digest := strings.ToUpper(hex.EncodeToString(sum[:]))
	pairs := make([]string, 0, len(sum))
	for i := 0; i < len(digest); i += 2 {
		pairs = append(pairs, digest[i:i+2])
	}
	assert.Equal(t, strings.Join(pairs, ":"), root.Fingerprint())
}

func TestDeriveMLDSA87CAGolden(t *testing.T) {
	root, err := DeriveMLDSA87CA(goldenPSK)
	require.NoError(t, err)

	// Regenerate the fixture with UPDATE_GOLDEN=1 only when the derivation is meant to change, which breaks every operator's pin
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		err = os.WriteFile("testdata/mldsa87-root.pem", root.CertPEM(), 0o600)
		require.NoError(t, err)
	}

	golden, err := os.ReadFile("testdata/mldsa87-root.pem")
	require.NoError(t, err)
	assert.Equal(t, string(golden), string(root.CertPEM()))

	// The root carries its own subject and the ML-DSA-87 algorithm
	assert.Equal(t, AlgorithmMLDSA87, root.Algorithm())
	assert.Equal(t, "Francis CA (ML-DSA-87)", root.Certificate().Subject.CommonName)
	assert.Equal(t, x509.MLDSA87, root.Certificate().SignatureAlgorithm)

	// The self-signature verifies
	err = root.Certificate().CheckSignatureFrom(root.Certificate())
	require.NoError(t, err)
}

func TestIssueWorkloadCertRejectsMismatchedAlgorithms(t *testing.T) {
	root, err := DeriveMLDSA87CA(goldenPSK)
	require.NoError(t, err)

	// An ML-DSA-87 CA never signs a classical key
	edPub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, err = root.IssueWorkloadCert(HostURI("host-1"), edPub, time.Hour)
	require.Error(t, err)

	// Other ML-DSA parameter sets are rejected
	k65, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	_, err = root.IssueWorkloadCert(HostURI("host-1"), k65.Public(), time.Hour)
	require.Error(t, err)
}

func TestWorkloadKeyEncoding(t *testing.T) {
	k, err := mldsa.GenerateKey(mldsa.MLDSA87())
	require.NoError(t, err)

	// A key round-trips through its SubjectPublicKeyInfo encoding
	spki, err := MarshalWorkloadKey(k.PublicKey())
	require.NoError(t, err)
	parsed, err := ParseWorkloadKey(spki)
	require.NoError(t, err)
	assert.True(t, parsed.Equal(k.PublicKey()))

	// Trailing bytes, truncation, and oversized input are rejected
	_, err = ParseWorkloadKey(append(bytes.Clone(spki), 0))
	require.Error(t, err)
	_, err = ParseWorkloadKey(spki[:len(spki)-1])
	require.Error(t, err)
	_, err = ParseWorkloadKey(make([]byte, maxWorkloadKeySPKISize+1))
	require.Error(t, err)
	_, err = ParseWorkloadKey(nil)
	require.Error(t, err)

	// Other ML-DSA parameter sets and other algorithms are rejected
	k65, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	spki65, err := x509.MarshalPKIXPublicKey(k65.Public())
	require.NoError(t, err)
	_, err = ParseWorkloadKey(spki65)
	require.Error(t, err)

	edPub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	spkiEd, err := x509.MarshalPKIXPublicKey(edPub)
	require.NoError(t, err)
	_, err = ParseWorkloadKey(spkiEd)
	require.Error(t, err)

	// The PEM wrapper is not accepted where DER is expected
	_, err = ParseWorkloadKey(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: spki}))
	require.Error(t, err)
}
