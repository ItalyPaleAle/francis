// Package cryptopolicy decides which credentials and TLS groups a member uses at each cluster feature floor
// Two feature levels belong to the switch from Ed25519 to ML-DSA-87: at floor 2 members start presenting ML-DSA-87, and at floor 3 they stop trusting Ed25519
package cryptopolicy

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/featurelevel"
	"github.com/italypaleale/francis/internal/legacycrypto"
	"github.com/italypaleale/francis/internal/tls/ca"
)

// Roots holds the cluster roots of both algorithms, derived from the runtime PSKs in order so index 0 of each is the primary
type Roots struct {
	MLDSA87 []*ca.CA
	Ed25519 []*ca.CA
}

// DeriveRoots derives the ML-DSA-87 and Ed25519 roots from the runtime PSKs
// Members that hold the PSKs can trust the ML-DSA-87 roots without widening trust, because only PSK holders can sign with either root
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

// Primary returns the primary CA of an algorithm, which signs new certificates
func (r *Roots) Primary(alg ca.Algorithm) *ca.CA {
	switch alg {
	case ca.AlgorithmMLDSA87:
		return r.MLDSA87[0]
	default:
		return r.Ed25519[0]
	}
}

// Pool returns the trust anchors at the given floor: both algorithms below level 3, and only ML-DSA-87 from level 3
func (r *Roots) Pool(floor components.FeatureLevel) *x509.CertPool {
	if floor >= components.FeatureLevelPQ {
		return ca.NewCertPool(r.MLDSA87)
	}
	return ca.NewCertPool(slices.Concat(r.MLDSA87, r.Ed25519))
}

// BundlePEM returns the PEM-encoded roots of an algorithm
func (r *Roots) BundlePEM(alg ca.Algorithm) [][]byte {
	cas := r.Ed25519
	if alg == ca.AlgorithmMLDSA87 {
		cas = r.MLDSA87
	}

	out := make([][]byte, len(cas))
	for i, c := range cas {
		out[i] = c.CertPEM()
	}
	return out
}

// PresentedAlgorithm returns the algorithm of the credentials a runtime or local host presents at the given floor
// Members switch to ML-DSA-87 at floor 2, while a member with forceLegacyCrypto set keeps Ed25519, which is only possible while it holds the floor at 1
func PresentedAlgorithm(floor components.FeatureLevel, forceLegacy bool) ca.Algorithm {
	if floor >= components.FeatureLevelTrustPQ && !forceLegacy {
		return ca.AlgorithmMLDSA87
	}
	return ca.AlgorithmEd25519
}

// LevelLimit returns the highest feature level a member's credentials let it report, for use with featurelevel.Report
// A member presenting Ed25519 can report up to level 2, since it trusts the ML-DSA-87 roots it derives or pins, and one presenting ML-DSA-87 has no limit from its credentials
// A member with forceLegacyCrypto set reports level 1, which keeps the cluster from switching while it's live
func LevelLimit(presented ca.Algorithm, forceLegacy bool) components.FeatureLevel {
	switch {
	case forceLegacy:
		return components.FeatureLevelBaseline
	case presented == ca.AlgorithmMLDSA87:
		return components.LatestFeatureLevel
	default:
		return components.FeatureLevelTrustPQ
	}
}

// ReachableLevel returns the highest feature level a member can reach, for use with featurelevel.CheckReachable
// forceLegacyCrypto keeps a member on Ed25519 credentials, so it can never go past level 1
func ReachableLevel(forceLegacy bool) components.FeatureLevel {
	if forceLegacy {
		return components.FeatureLevelBaseline
	}
	return components.LatestFeatureLevel
}

// CurvePreferences returns the key exchange groups allowed at a floor
// At level 1 it returns nil, which keeps Go's defaults, already including the X25519MLKEM768 hybrid
// At level 2 it requires a hybrid group, and at level 3 it offers only SecP384r1MLKEM1024, so strict clients never pay for a HelloRetryRequest
// Go treats the list as a set and applies its own preference order, so between peers that offer both hybrids at level 2 it picks X25519MLKEM768
func CurvePreferences(floor components.FeatureLevel) []tls.CurveID {
	switch {
	case floor >= components.FeatureLevelPQ:
		return []tls.CurveID{tls.SecP384r1MLKEM1024}
	case floor >= components.FeatureLevelTrustPQ:
		return []tls.CurveID{tls.SecP384r1MLKEM1024, tls.X25519MLKEM768}
	default:
		return nil
	}
}

// allowsCurve reports whether a negotiated group is allowed at a floor
func allowsCurve(floor components.FeatureLevel, id tls.CurveID) bool {
	prefs := CurvePreferences(floor)
	return prefs == nil || slices.Contains(prefs, id)
}

// ApplyClient returns a copy of a client TLS config restricted to the groups allowed at the floor
func ApplyClient(cfg *tls.Config, floor components.FeatureLevel) *tls.Config {
	prefs := CurvePreferences(floor)
	if prefs == nil {
		return cfg
	}

	out := cfg.Clone()
	out.CurvePreferences = prefs
	return out
}

// ServerConfigForClient returns a tls.Config.GetConfigForClient function that restricts the server's groups to those allowed at the current floor
// The base config must not set GetConfigForClient itself, and must disable session tickets, since a config returned here would otherwise resume sessions of the base config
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

// ErrPolicy is returned when a connection doesn't meet the crypto policy of the floor
var ErrPolicy = errors.New("connection does not meet the cluster crypto policy")

// CheckConnection checks a finished handshake against the policy of the floor: from level 2 the group must be a hybrid, and from level 3 the peer must present ML-DSA-87
// It runs from tls.Config.VerifyConnection, which Go also calls on resumed connections
func CheckConnection(floor components.FeatureLevel, cs tls.ConnectionState) error {
	if cs.DidResume {
		return fmt.Errorf("%w: TLS session resumption is not allowed", ErrPolicy)
	}
	if !allowsCurve(floor, cs.CurveID) {
		return fmt.Errorf("%w: key exchange group %v is not allowed at feature level %d", ErrPolicy, cs.CurveID, floor)
	}

	if floor >= components.FeatureLevelPQ && len(cs.PeerCertificates) > 0 {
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

// PeerAlgorithm returns the algorithm of the leaf certificate a peer presented on a connection, and false when it presented none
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
