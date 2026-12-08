// Package cryptopolicy selects the certificate algorithms and TLS key exchange groups for each cluster feature floor
package cryptopolicy

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/legacycrypto"
	"github.com/italypaleale/francis/internal/tls/ca"
)

// Roots holds the ML-DSA-87 and Ed25519 CA bundles derived from the runtime PSKs (index 0 is the primary issuer)
type Roots struct {
	MLDSA87 []*ca.CA
	Ed25519 []*ca.CA
}

// DeriveRoots derives the ML-DSA-87 and Ed25519 CA bundles from the runtime PSKs
func DeriveRoots(psks [][]byte) (*Roots, error) {
	pq, err := ca.MLDSA87Bundle(psks)
	if err != nil {
		return nil, err
	}

	ed, err := legacycrypto.Ed25519Bundle(psks)
	if err != nil {
		return nil, err
	}

	return &Roots{MLDSA87: pq, Ed25519: ed}, nil
}

// Primary returns the primary CA for the given algorithm
func (r *Roots) Primary(alg ca.Algorithm) *ca.CA {
	switch alg {
	case ca.AlgorithmMLDSA87:
		return r.MLDSA87[0]
	default:
		return r.Ed25519[0]
	}
}

// Pool returns the trusted root pool for the given floor: both algorithms below the PQ level, and ML-DSA-87 only from it
func (r *Roots) Pool(floor components.FeatureLevel) *x509.CertPool {
	if floor >= featurelevels.PQ() {
		return ca.NewCertPool(r.MLDSA87)
	}

	return ca.NewCertPool(slices.Concat(r.MLDSA87, r.Ed25519))
}

// CAs returns the CAs for the given algorithm, primary first
func (r *Roots) CAs(alg ca.Algorithm) []*ca.CA {
	if alg == ca.AlgorithmMLDSA87 {
		return r.MLDSA87
	}
	return r.Ed25519
}

// BundlePEM returns the PEM-encoded root certificates for the given algorithm
func (r *Roots) BundlePEM(alg ca.Algorithm) [][]byte {
	cas := r.CAs(alg)
	out := make([][]byte, len(cas))
	for i, c := range cas {
		out[i] = c.CertPEM()
	}
	return out
}

// PresentedAlgorithm returns the certificate algorithm a runtime or local host presents at the given floor
func PresentedAlgorithm(floor components.FeatureLevel, forceLegacy bool) ca.Algorithm {
	if floor >= featurelevels.TrustPQ() && !forceLegacy {
		return ca.AlgorithmMLDSA87
	}

	return ca.AlgorithmEd25519
}

// LevelLimit returns the maximum feature level a node can report based on the certificate algorithm it currently presents
func LevelLimit(presented ca.Algorithm, forceLegacy bool) components.FeatureLevel {
	switch {
	case forceLegacy:
		return 0
	case presented == ca.AlgorithmMLDSA87:
		return featurelevels.Latest()
	default:
		return featurelevels.TrustPQ()
	}
}

// ReachableLevel returns the highest feature level a node can support (the baseline level 0 when forceLegacyCrypto is enabled)
func ReachableLevel(forceLegacy bool) components.FeatureLevel {
	if forceLegacy {
		return 0
	}

	return featurelevels.Latest()
}

// CurvePreferences returns the TLS key exchange groups allowed at the given floor
// The baseline returns nil (Go defaults, which include X25519MLKEM768); the TrustPQ level requires a hybrid group; the PQ level allows only SecP384r1MLKEM1024
func CurvePreferences(floor components.FeatureLevel) []tls.CurveID {
	switch {
	case floor >= featurelevels.PQ():
		return []tls.CurveID{tls.SecP384r1MLKEM1024}
	case floor >= featurelevels.TrustPQ():
		return []tls.CurveID{tls.SecP384r1MLKEM1024, tls.X25519MLKEM768}
	default:
		return nil
	}
}

// allowsCurve reports whether id is permitted at the given floor
func allowsCurve(floor components.FeatureLevel, id tls.CurveID) bool {
	prefs := CurvePreferences(floor)
	return prefs == nil || slices.Contains(prefs, id)
}

// ApplyClient returns a shallow copy of cfg with CurvePreferences restricted to those allowed at the given floor
func ApplyClient(cfg *tls.Config, floor components.FeatureLevel) *tls.Config {
	prefs := CurvePreferences(floor)
	if prefs == nil {
		return cfg
	}

	out := cfg.Clone()
	out.CurvePreferences = prefs
	return out
}

// ServerConfigForClient returns a GetConfigForClient callback that restricts server CurvePreferences based on the current floor
// The base config must disable session tickets and must not set GetConfigForClient itself
func ServerConfigForClient(base *tls.Config, floor *featurelevel.Floor) func(*tls.ClientHelloInfo) (*tls.Config, error) {
	return func(*tls.ClientHelloInfo) (*tls.Config, error) {
		prefs := CurvePreferences(floor.Get())
		if prefs == nil {
			return nil, nil
		}

		out := base.Clone()
		out.GetConfigForClient = nil
		out.CurvePreferences = prefs
		return out, nil
	}
}

// ErrPolicy is returned when a TLS connection violates the cluster crypto policy for the current floor
var ErrPolicy = errors.New("connection does not meet the cluster crypto policy")

// CheckConnection verifies that a completed TLS handshake satisfies the policy for the given floor
func CheckConnection(floor components.FeatureLevel, cs tls.ConnectionState) error {
	if cs.DidResume {
		return fmt.Errorf("%w: TLS session resumption is not allowed", ErrPolicy)
	}
	if !allowsCurve(floor, cs.CurveID) {
		return fmt.Errorf("%w: key exchange group %v is not allowed at feature level %d", ErrPolicy, cs.CurveID, floor)
	}

	if floor >= featurelevels.PQ() && len(cs.PeerCertificates) > 0 {
		alg, err := ca.CertAlgorithm(cs.PeerCertificates[0])
		if err != nil {
			return fmt.Errorf("%w: %w", ErrPolicy, err)
		}

		if alg != ca.AlgorithmMLDSA87 {
			return fmt.Errorf("%w: peer presented a %s certificate at feature level %d", ErrPolicy, alg, floor)
		}
	}

	return nil
}

// PeerAlgorithm returns the public key algorithm of the peer's leaf certificate, or false if no certificate was presented
func PeerAlgorithm(cs tls.ConnectionState) (ca.Algorithm, bool) {
	if len(cs.PeerCertificates) == 0 {
		return "", false
	}

	alg, err := ca.CertAlgorithm(cs.PeerCertificates[0])
	if err != nil {
		return "", false
	}

	return alg, true
}
