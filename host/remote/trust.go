package remote

import (
	"crypto"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/internal/tls/certholder"
	"github.com/italypaleale/francis/protocol"
)

// trustStore keeps the host's trust anchors in two partitions, Ed25519 and ML-DSA-87, and publishes their union to the cert holder
// Bundles from the runtime replace only the partitions they carry, under rules that keep a session authenticated with Ed25519 from ever changing ML-DSA-87 trust, so a forged Ed25519 root can't undermine post-quantum trust
type trustStore struct {
	mu sync.Mutex

	holder *certholder.Holder
	// pinned is false on the explicitly unpinned development path, which accepts in-band roots of both algorithms as it always has
	pinned bool
	// pinnedAlgorithms lists the algorithms of the configured pins, which the host reports to the runtime
	pinnedAlgorithms []string

	ed25519 []*x509.Certificate
	mldsa87 []*x509.Certificate
	// retired is set once the cluster retired Ed25519, after which Ed25519 roots are rejected
	retired bool
}

// newTrustStore seeds the partitions from the configured pins, or starts empty on the unpinned path
func newTrustStore(holder *certholder.Holder, pinnedPEM [][]byte) (*trustStore, error) {
	t := &trustStore{
		holder: holder,
		pinned: len(pinnedPEM) > 0,
	}

	for _, p := range pinnedPEM {
		certs, err := parseRootsPEM(p)
		if err != nil {
			return nil, fmt.Errorf("failed to parse pinned CA: %w", err)
		}
		for _, c := range certs {
			alg, err := ca.CertAlgorithm(c)
			if err != nil {
				return nil, fmt.Errorf("unsupported pinned CA: %w", err)
			}
			switch alg {
			case ca.AlgorithmMLDSA87:
				t.mldsa87 = append(t.mldsa87, c)
			default:
				t.ed25519 = append(t.ed25519, c)
			}
		}
	}
	if len(t.ed25519) > 0 {
		t.pinnedAlgorithms = append(t.pinnedAlgorithms, string(ca.AlgorithmEd25519))
	}
	if len(t.mldsa87) > 0 {
		t.pinnedAlgorithms = append(t.pinnedAlgorithms, string(ca.AlgorithmMLDSA87))
	}

	// A host whose pins hold only the ML-DSA-87 root never trusts Ed25519, even before it learns the cluster level
	if t.pinned && len(t.ed25519) == 0 {
		t.retired = true
	}

	t.publishLocked()
	return t, nil
}

// trustsMLDSA87 reports whether the host trusts at least one ML-DSA-87 root, which puts it at crypto level 2 or higher
func (t *trustStore) trustsMLDSA87() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.mldsa87) > 0
}

// legacyRetired reports whether the host stopped trusting Ed25519
func (t *trustStore) legacyRetired() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.retired
}

// apply applies the bundles a runtime sent on a session
// sessionAlg is the algorithm of the certificate the runtime presented on the session, and mainAlg the algorithm of the session's main bundle, which follows its protocol version
func (t *trustStore) apply(sessionAlg ca.Algorithm, mainAlg ca.Algorithm, main [][]byte, extra protocol.CryptoBundles) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	// Only a session authenticated with ML-DSA-87, or the unpinned development path, may change ML-DSA-87 trust or retire Ed25519
	pqAuthenticated := sessionAlg == ca.AlgorithmMLDSA87 || !t.pinned

	// Collect the partitions the bundles carry, validating every root before changing anything
	var (
		newEd, newPQ []*x509.Certificate
		hasEd, hasPQ bool
	)
	switch mainAlg {
	case ca.AlgorithmMLDSA87:
		if len(main) > 0 && pqAuthenticated {
			certs, err := parseBundle(main, ca.AlgorithmMLDSA87)
			if err != nil {
				return err
			}
			newPQ, hasPQ = certs, true
		}
		if len(extra.LegacyCABundlePEM) > 0 {
			certs, err := parseBundle(extra.LegacyCABundlePEM, ca.AlgorithmEd25519)
			if err != nil {
				return err
			}
			newEd, hasEd = certs, true
		}
	default:
		// A v1 bundle carries only Ed25519 roots, so it never touches ML-DSA-87 trust
		if len(main) > 0 {
			certs, err := parseBundle(main, ca.AlgorithmEd25519)
			if err != nil {
				return err
			}
			newEd, hasEd = certs, true
		}
		if len(extra.PQCABundlePEM) > 0 && pqAuthenticated {
			certs, err := parseBundle(extra.PQCABundlePEM, ca.AlgorithmMLDSA87)
			if err != nil {
				return err
			}
			newPQ, hasPQ = certs, true
		}
	}

	// Retiring Ed25519 needs an ML-DSA-87 session, and once retired, Ed25519 roots are rejected
	retire := pqAuthenticated && (extra.RetireLegacy || extra.CryptoFloor >= 3)
	if retire {
		t.retired = true
	}
	if t.retired {
		hasEd = false
		t.ed25519 = nil
	}

	if hasEd {
		t.ed25519 = newEd
	}
	if hasPQ {
		t.mldsa87 = newPQ
	}

	t.publishLocked()
	return nil
}

// retireLegacy drops the Ed25519 roots once the cluster retired Ed25519, which only a session authenticated with ML-DSA-87 can report
func (t *trustStore) retireLegacy(sessionAlg ca.Algorithm) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.retired || (sessionAlg != ca.AlgorithmMLDSA87 && t.pinned) {
		return false
	}
	t.retired = true
	t.ed25519 = nil
	t.publishLocked()
	return true
}

// verifyLeaf checks a replacement workload certificate before it's installed: it must chain to an accepted root of its own algorithm, carry the host's identity, and certify the submitted key
func (t *trustStore) verifyLeaf(leaf *x509.Certificate, hostID string, submitted interface{ Equal(x crypto.PublicKey) bool }) error {
	t.mu.Lock()
	var roots []*x509.Certificate
	alg, err := ca.CertAlgorithm(leaf)
	if err == nil {
		if alg == ca.AlgorithmMLDSA87 {
			roots = t.mldsa87
		} else if !t.retired {
			roots = t.ed25519
		}
	}
	t.mu.Unlock()
	if err != nil {
		return err
	}

	// On the unpinned path with nothing trusted yet, the certificate is accepted as it always has been
	if len(roots) > 0 {
		pool := x509.NewCertPool()
		for _, r := range roots {
			pool.AddCert(r)
		}
		_, err = leaf.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
		if err != nil {
			return fmt.Errorf("issued certificate doesn't chain to a trusted %s root: %w", alg, err)
		}
	} else if t.pinned {
		return fmt.Errorf("issued certificate uses %s, which the host doesn't trust", alg)
	}

	if hostID != "" {
		id, err := ca.HostIDFromCert(leaf)
		if err != nil {
			return err
		}
		if id != hostID {
			return fmt.Errorf("issued certificate is for host %q instead of %q", id, hostID)
		}
	}

	if !submitted.Equal(leaf.PublicKey) {
		return errors.New("issued certificate doesn't certify the submitted key")
	}
	return nil
}

// publishLocked installs the union of the partitions in the cert holder
// With no root at all, which only happens on the unpinned path before the first bootstrap, the holder keeps no pool so the first connection is accepted
func (t *trustStore) publishLocked() {
	if len(t.ed25519) == 0 && len(t.mldsa87) == 0 {
		t.holder.SetRoots(nil)
		return
	}

	pool := x509.NewCertPool()
	for _, c := range slices.Concat(t.mldsa87, t.ed25519) {
		pool.AddCert(c)
	}
	t.holder.SetRoots(pool)
}

// parseBundle parses a bundle of PEM-encoded roots, requiring every root to use the given algorithm
func parseBundle(pems [][]byte, alg ca.Algorithm) ([]*x509.Certificate, error) {
	out := make([]*x509.Certificate, 0, len(pems))
	for _, p := range pems {
		certs, err := parseRootsPEM(p)
		if err != nil {
			return nil, fmt.Errorf("failed to parse trust bundle: %w", err)
		}
		for _, c := range certs {
			got, err := ca.CertAlgorithm(c)
			if err != nil || got != alg {
				return nil, fmt.Errorf("trust bundle for %s holds a root of another algorithm", alg)
			}
			if !c.IsCA {
				return nil, errors.New("trust bundle holds a certificate that isn't a CA")
			}
			out = append(out, c)
		}
	}
	return out, nil
}

// parseRootsPEM parses every certificate in a PEM document, skipping any text outside of PEM blocks
func parseRootsPEM(data []byte) ([]*x509.Certificate, error) {
	var out []*x509.Certificate
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	if len(out) == 0 {
		return nil, errors.New("no certificate found in PEM data")
	}
	return out, nil
}
