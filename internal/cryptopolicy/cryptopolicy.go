// Package cryptopolicy decides which credentials and TLS groups a member uses at each cluster crypto level
// The cluster records the lowest level of its live members as a floor that only rises, and every member follows it: at floor 2 members start presenting ML-DSA-87, and at floor 3 they stop trusting Ed25519
package cryptopolicy

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/italypaleale/francis/components"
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
func (r *Roots) Pool(floor components.CryptoLevel) *x509.CertPool {
	if floor >= components.CryptoLevelPQ {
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
func PresentedAlgorithm(floor components.CryptoLevel, forceLegacy bool) ca.Algorithm {
	if floor >= components.CryptoLevelTrustPQ && !forceLegacy {
		return ca.AlgorithmMLDSA87
	}
	return ca.AlgorithmEd25519
}

// MemberLevel returns the level a runtime or local host reports, which derive both roots from their PSKs and so always trust ML-DSA-87
// A member with forceLegacyCrypto set reports level 1, which keeps the cluster from switching while it's live
func MemberLevel(presented ca.Algorithm, forceLegacy bool) components.CryptoLevel {
	switch {
	case forceLegacy:
		return components.CryptoLevelLegacy
	case presented == ca.AlgorithmMLDSA87:
		return components.CryptoLevelPQ
	default:
		return components.CryptoLevelTrustPQ
	}
}

// Floor tracks the cluster crypto floor a member observed, which only rises
// Subscribers are notified, in order and outside of any lock, each time the floor rises
type Floor struct {
	level atomic.Int64

	mu   sync.Mutex
	subs []func(components.CryptoLevel)
}

// NewFloor returns a Floor starting at level 1
func NewFloor() *Floor {
	f := &Floor{}
	f.level.Store(int64(components.CryptoLevelLegacy))
	return f
}

// Get returns the observed floor
func (f *Floor) Get() components.CryptoLevel {
	return components.CryptoLevel(f.level.Load())
}

// Observe records a floor reported by the provider or a runtime, and reports whether it raised the observed floor
// A lower or invalid value is ignored, since the floor never decreases
func (f *Floor) Observe(level components.CryptoLevel) bool {
	if !level.Valid() {
		return false
	}

	// Serialize raises so subscribers see them in order
	f.mu.Lock()
	defer f.mu.Unlock()

	if int64(level) <= f.level.Load() {
		return false
	}
	f.level.Store(int64(level))

	for _, fn := range f.subs {
		fn(level)
	}
	return true
}

// Subscribe registers a function called with the new floor each time the floor rises
// It is called while raises are serialized, so it must not call Observe
func (f *Floor) Subscribe(fn func(components.CryptoLevel)) {
	f.mu.Lock()
	f.subs = append(f.subs, fn)
	f.mu.Unlock()
}

// CurvePreferences returns the key exchange groups allowed at a floor
// At level 1 it returns nil, which keeps Go's defaults, already including the X25519MLKEM768 hybrid
// At level 2 it requires a hybrid group, and at level 3 it offers only SecP384r1MLKEM1024, so strict clients never pay for a HelloRetryRequest
// Go treats the list as a set and applies its own preference order, so between peers that offer both hybrids at level 2 it picks X25519MLKEM768
func CurvePreferences(floor components.CryptoLevel) []tls.CurveID {
	switch {
	case floor >= components.CryptoLevelPQ:
		return []tls.CurveID{tls.SecP384r1MLKEM1024}
	case floor >= components.CryptoLevelTrustPQ:
		return []tls.CurveID{tls.SecP384r1MLKEM1024, tls.X25519MLKEM768}
	default:
		return nil
	}
}

// allowsCurve reports whether a negotiated group is allowed at a floor
func allowsCurve(floor components.CryptoLevel, id tls.CurveID) bool {
	prefs := CurvePreferences(floor)
	return prefs == nil || slices.Contains(prefs, id)
}

// ApplyClient returns a copy of a client TLS config restricted to the groups allowed at the floor
func ApplyClient(cfg *tls.Config, floor components.CryptoLevel) *tls.Config {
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
func ServerConfigForClient(base *tls.Config, floor *Floor) func(*tls.ClientHelloInfo) (*tls.Config, error) {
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
func CheckConnection(floor components.CryptoLevel, cs tls.ConnectionState) error {
	if cs.DidResume {
		return fmt.Errorf("%w: TLS session resumption is not allowed", ErrPolicy)
	}
	if !allowsCurve(floor, cs.CurveID) {
		return fmt.Errorf("%w: key exchange group %v is not allowed at crypto level %d", ErrPolicy, cs.CurveID, floor)
	}

	if floor >= components.CryptoLevelPQ && len(cs.PeerCertificates) > 0 {
		alg, err := ca.CertAlgorithm(cs.PeerCertificates[0])
		if err != nil {
			return fmt.Errorf("%w: %w", ErrPolicy, err)
		}
		if alg != ca.AlgorithmMLDSA87 {
			return fmt.Errorf("%w: peer presented a %s certificate at crypto level %d", ErrPolicy, alg, floor)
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
