package ca

import (
	"bytes"
	"crypto"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/url"
	"strings"
	"time"
)

// TrustDomain is the SPIFFE trust domain for all Francis identities
const TrustDomain = "francis"

const (
	// clockSkew is applied to the certificates' issue tmestamp
	clockSkew = 5 * time.Minute

	// mldsa87HKDFInfo domain-separates the ML-DSA-87 CA key derivation from any other use of the runtime PSK, including the Ed25519 CA derivation
	mldsa87HKDFInfo = "francis-ca-mldsa87-v1"

	// mldsa87CommonName is the subject of the ML-DSA-87 root, distinct from the Ed25519 root so operators can tell the two apart
	mldsa87CommonName = "Francis CA (ML-DSA-87)"

	// minPSKLen is the minimum number of bytes a runtime PSK must carry to resist offline brute-force against the public CA certificate
	minPSKLen = 32

	// maxWorkloadCertTTL caps the lifetime of an issued leaf certificate
	// The CA publishes no CRL or OCSP, so the system relies on short lifetimes as the de-facto revocation mechanism, and this ceiling bounds how long a leaked key stays usable
	// It is generous enough for the long-lived runtime-server and local-mode certificates while rejecting absurd values
	maxWorkloadCertTTL = 365 * 24 * time.Hour
)

var (
	// caHKDFSalt is a fixed salt for the CA key derivation
	caHKDFSalt = []byte("francis-ca-salt-v1")

	// caEpoch is a fixed validity start for the deterministic CA certificate
	// Using a constant rather than time.Now keeps the CA certificate byte-identical across runtimes and restarts
	caEpoch = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

	// caNotAfter is a fixed, far-future expiry for the deterministic CA certificate
	caNotAfter = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
)

// Algorithm identifies the signature algorithm of a CA, which is also the only algorithm of the leaf keys it signs
type Algorithm string

const (
	// AlgorithmEd25519 is the classical algorithm of the original cluster CA, kept for compatibility until a cluster retires it
	AlgorithmEd25519 Algorithm = "Ed25519"
	// AlgorithmMLDSA87 is the post-quantum algorithm (FIPS 204, ML-DSA-87) of the current cluster CA
	AlgorithmMLDSA87 Algorithm = "ML-DSA-87"
)

// CA is a deterministic certificate authority derived from a runtime PSK
// Every runtime provisioned with the same PSK derives a byte-identical CA, which lets the small set of runtimes act as one issuer without coordination
type CA struct {
	alg     Algorithm
	signer  crypto.Signer
	cert    *x509.Certificate
	certDER []byte
}

// DeriveSeed derives a deterministic key seed of the given size from a runtime PSK, domain-separated by info
// Each algorithm uses its own info string, so the keys of different algorithms are independent even though they come from the same PSK
func DeriveSeed(psk []byte, info string, size int) ([]byte, error) {
	if len(psk) < minPSKLen {
		return nil, fmt.Errorf("runtime PSK must be at least %d bytes", minPSKLen)
	}

	seed, err := hkdf.Key(sha256.New, psk, caHKDFSalt, info, size)
	if err != nil {
		return nil, fmt.Errorf("failed to derive CA seed: %w", err)
	}
	return seed, nil
}

// DeriveMLDSA87CA derives the deterministic ML-DSA-87 CA from a single runtime PSK
func DeriveMLDSA87CA(psk []byte) (*CA, error) {
	seed, err := DeriveSeed(psk, mldsa87HKDFInfo, mldsa.PrivateKeySize)
	if err != nil {
		return nil, err
	}

	priv, err := mldsa.NewPrivateKey(mldsa.MLDSA87(), seed)
	if err != nil {
		return nil, fmt.Errorf("failed to derive ML-DSA-87 CA key: %w", err)
	}

	// The self-signature must be deterministic so the root is byte-identical everywhere, while leaves keep the hedged signatures of the plain key
	root, err := newDeterministicRoot(deterministicMLDSASigner{key: priv}, mldsa87CommonName)
	if err != nil {
		return nil, err
	}
	root.signer = priv
	return root, nil
}

// MLDSA87Bundle derives one ML-DSA-87 CA per PSK, preserving order so index 0 is the primary used to mint new certificates
func MLDSA87Bundle(psks [][]byte) ([]*CA, error) {
	return deriveBundle(psks, DeriveMLDSA87CA)
}

// NewDeterministicRoot builds a self-signed CA whose certificate depends only on the signer's key and the common name
// The signer must produce deterministic signatures, which Ed25519 always does
func NewDeterministicRoot(signer crypto.Signer, commonName string) (*CA, error) {
	return newDeterministicRoot(signer, commonName)
}

// DeriveBundle derives one CA per PSK with the given derivation function, preserving order so index 0 is the primary
func DeriveBundle(psks [][]byte, derive func([]byte) (*CA, error)) ([]*CA, error) {
	return deriveBundle(psks, derive)
}

func deriveBundle(psks [][]byte, derive func([]byte) (*CA, error)) ([]*CA, error) {
	if len(psks) == 0 {
		return nil, errors.New("at least one runtime PSK is required")
	}

	out := make([]*CA, len(psks))
	for i, psk := range psks {
		cur, err := derive(psk)
		if err != nil {
			return nil, fmt.Errorf("failed to derive CA for PSK at index %d: %w", i, err)
		}
		out[i] = cur
	}
	return out, nil
}

func newDeterministicRoot(signer crypto.Signer, commonName string) (*CA, error) {
	pub := signer.Public()
	alg, err := AlgorithmOf(pub)
	if err != nil {
		return nil, err
	}
	pubBytes, err := publicKeyBytes(pub)
	if err != nil {
		return nil, err
	}

	// Build a fully deterministic self-signed CA certificate
	// Every field is constant so the encoded certificate is byte-identical across runtimes and restarts, which is what lets the public cert be pinned out-of-band
	trustURI := &url.URL{Scheme: "spiffe", Host: TrustDomain}
	tpl := &x509.Certificate{
		SerialNumber:          serialFromKey(pubBytes),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             caEpoch,
		NotAfter:              caNotAfter,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
		URIs:                  []*url.URL{trustURI},
	}

	// The signer is deterministic, so the random reader is ignored and the resulting DER is stable
	certDER, err := x509.CreateCertificate(rand.Reader, tpl, tpl, pub, signer)
	if err != nil {
		return nil, fmt.Errorf("failed to create CA certificate: %w", err)
	}

	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		return nil, fmt.Errorf("failed to parse CA certificate: %w", err)
	}

	return &CA{alg: alg, signer: signer, cert: cert, certDER: certDER}, nil
}

// deterministicMLDSASigner signs with ML-DSA's deterministic variant
// x509.CreateCertificate calls Sign, which is randomized for ML-DSA, so the wrapper is what keeps the self-signed root byte-identical across runtimes
type deterministicMLDSASigner struct {
	key *mldsa.PrivateKey
}

func (d deterministicMLDSASigner) Public() crypto.PublicKey {
	return d.key.Public()
}

func (d deterministicMLDSASigner) Sign(_ io.Reader, msg []byte, opts crypto.SignerOpts) ([]byte, error) {
	return d.key.SignDeterministic(msg, opts)
}

// AlgorithmOf returns the algorithm of a public key, accepting only Ed25519 and ML-DSA-87 keys
func AlgorithmOf(pub crypto.PublicKey) (Algorithm, error) {
	switch k := pub.(type) {
	case ed25519.PublicKey:
		if len(k) != ed25519.PublicKeySize {
			return "", errors.New("invalid Ed25519 public key")
		}
		return AlgorithmEd25519, nil
	case *mldsa.PublicKey:
		if k == nil || k.Parameters() != mldsa.MLDSA87() {
			return "", errors.New("unsupported ML-DSA parameter set: only ML-DSA-87 is accepted")
		}
		return AlgorithmMLDSA87, nil
	default:
		return "", fmt.Errorf("unsupported public key type %T", pub)
	}
}

// CertAlgorithm returns the algorithm of a certificate's public key
func CertAlgorithm(cert *x509.Certificate) (Algorithm, error) {
	if cert == nil {
		return "", errors.New("certificate is nil")
	}
	return AlgorithmOf(cert.PublicKey)
}

// GenerateKey generates a fresh workload key pair for the given algorithm
func GenerateKey(alg Algorithm) (crypto.Signer, error) {
	switch alg {
	case AlgorithmMLDSA87:
		return mldsa.GenerateKey(mldsa.MLDSA87())
	case AlgorithmEd25519:
		_, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		return priv, nil
	default:
		return nil, fmt.Errorf("unsupported algorithm %q", alg)
	}
}

// publicKeyBytes returns the raw encoding of a supported public key
func publicKeyBytes(pub crypto.PublicKey) ([]byte, error) {
	switch k := pub.(type) {
	case ed25519.PublicKey:
		return k, nil
	case *mldsa.PublicKey:
		return k.Bytes(), nil
	default:
		return nil, fmt.Errorf("unsupported public key type %T", pub)
	}
}

// Algorithm returns the CA's signature algorithm
func (c *CA) Algorithm() Algorithm {
	return c.alg
}

// Certificate returns the self-signed CA certificate
func (c *CA) Certificate() *x509.Certificate {
	return c.cert
}

// CertPEM returns the PEM-encoded CA certificate, used by the pinning subcommand and handed to hosts in-band
func (c *CA) CertPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.certDER})
}

// IssueWorkloadCert signs a short-lived leaf certificate for the given SPIFFE URI and public key
// The leaf carries both server and client auth so a host can act as a peer server and a peer client with one certificate
// The key must use the CA's own algorithm, so a chain never mixes a classical leaf with a post-quantum root or the other way around
func (c *CA) IssueWorkloadCert(spiffeURI *url.URL, pub crypto.PublicKey, ttl time.Duration) ([]byte, error) {
	err := validateSPIFFEURI(spiffeURI)
	if err != nil {
		return nil, err
	}
	alg, err := AlgorithmOf(pub)
	if err != nil {
		return nil, err
	}
	if alg != c.alg {
		return nil, fmt.Errorf("a %s CA can't sign a %s key", c.alg, alg)
	}
	if ttl <= 0 {
		return nil, errors.New("certificate TTL must be positive")
	}

	// Enforce a maximum lifetime
	if ttl > maxWorkloadCertTTL {
		return nil, fmt.Errorf("certificate TTL must not exceed %v", maxWorkloadCertTTL)
	}

	// Generate a random serial because issuance is distributed across runtimes and the certificates are never persisted, so a counter could collide
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, fmt.Errorf("failed to generate serial number: %w", err)
	}

	now := time.Now()
	tpl := &x509.Certificate{
		SerialNumber:          serial,
		NotBefore:             now.Add(-clockSkew),
		NotAfter:              now.Add(ttl).Add(clockSkew),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		URIs:                  []*url.URL{spiffeURI},
	}

	der, err := x509.CreateCertificate(rand.Reader, tpl, c.cert, pub, c.signer)
	if err != nil {
		return nil, fmt.Errorf("failed to create workload certificate: %w", err)
	}
	return der, nil
}

// RuntimeURI returns the SPIFFE identity for a runtime
func RuntimeURI(runtimeID string) *url.URL {
	return &url.URL{
		Scheme: "spiffe",
		Host:   TrustDomain,
		Path:   "/runtime/" + runtimeID,
	}
}

// HostURI returns the SPIFFE identity for a host
func HostURI(hostID string) *url.URL {
	return &url.URL{
		Scheme: "spiffe",
		Host:   TrustDomain,
		Path:   "/host/" + hostID,
	}
}

// validateSPIFFEURI enforces that a SPIFFE identity belongs to TrustDomain with no userinfo, query, fragment, or multi-segment ID
func validateSPIFFEURI(u *url.URL) error {
	if u == nil {
		return errors.New("SPIFFE URI is required")
	}

	if u.Scheme != "spiffe" {
		return fmt.Errorf("invalid SPIFFE URI %q: scheme must be spiffe", u.String())
	}
	if u.Host != TrustDomain {
		return fmt.Errorf("invalid SPIFFE URI %q: trust domain must be %q", u.String(), TrustDomain)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("invalid SPIFFE URI %q: userinfo, query, and fragment are not allowed", u.String())
	}

	switch {
	case strings.HasPrefix(u.Path, HostPrefix):
		id := strings.TrimPrefix(u.Path, HostPrefix)
		if id == "" || strings.ContainsRune(id, '/') {
			return fmt.Errorf("invalid SPIFFE host URI %q: host ID must be a single non-empty path segment", u.String())
		}
	case strings.HasPrefix(u.Path, RuntimePrefix):
		id := strings.TrimPrefix(u.Path, RuntimePrefix)
		if id == "" || strings.ContainsRune(id, '/') {
			return fmt.Errorf("invalid SPIFFE runtime URI %q: runtime ID must be a single non-empty path segment", u.String())
		}
	default:
		return fmt.Errorf("invalid SPIFFE URI %q: unknown namespace", u.String())
	}

	return nil
}

// serialFromKey derives a stable, positive serial number from a public key's encoding so the CA certificate stays deterministic
func serialFromKey(pub []byte) *big.Int {
	sum := sha256.Sum256(pub)
	// The low 16 bytes are interpreted as an unsigned integer, which is always positive
	return new(big.Int).SetBytes(sum[:16])
}

// maxWorkloadKeySPKISize bounds the encoded workload key accepted from a host, well above the size of an ML-DSA-87 SubjectPublicKeyInfo
const maxWorkloadKeySPKISize = 4096

// MarshalWorkloadKey encodes a v2 workload public key as DER SubjectPublicKeyInfo
func MarshalWorkloadKey(pub *mldsa.PublicKey) ([]byte, error) {
	_, err := AlgorithmOf(pub)
	if err != nil {
		return nil, err
	}
	return x509.MarshalPKIXPublicKey(pub)
}

// ParseWorkloadKey decodes a v2 workload public key from DER SubjectPublicKeyInfo, accepting only ML-DSA-87 keys
// It checks the size, the encoding, the algorithm, and the parameter set before the key is signed into a certificate
func ParseWorkloadKey(spki []byte) (*mldsa.PublicKey, error) {
	if len(spki) == 0 || len(spki) > maxWorkloadKeySPKISize {
		return nil, errors.New("invalid workload public key size")
	}

	parsed, err := x509.ParsePKIXPublicKey(spki)
	if err != nil {
		return nil, fmt.Errorf("invalid workload public key encoding: %w", err)
	}
	pub, ok := parsed.(*mldsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("workload public key must be ML-DSA-87, got %T", parsed)
	}
	if pub.Parameters() != mldsa.MLDSA87() {
		return nil, fmt.Errorf("workload public key must be ML-DSA-87, got %s", pub.Parameters())
	}

	// Reject trailing or non-canonical encodings, so a key has exactly one accepted encoding
	canonical, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil || !bytes.Equal(canonical, spki) {
		return nil, errors.New("workload public key is not canonically encoded")
	}
	return pub, nil
}
