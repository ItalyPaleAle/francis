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

// trustStore manages the host's Ed25519 and ML-DSA-87 trusted root certificates and updates the cert holder
// Sessions authenticated with Ed25519 cannot modify ML-DSA-87 roots or retire Ed25519 trust
type trustStore struct {
	mu sync.Mutex

	holder *certholder.Holder
	// pinned is false when WithUnsafeNoPinnedCA is used
	pinned bool
	// pinnedAlgorithms lists the algorithms present in the initial pinned CA bundle
	pinnedAlgorithms []string

	ed25519 []*x509.Certificate
	mldsa87 []*x509.Certificate
	// retired is true once the cluster has retired Ed25519 credentials
	retired bool
}

// newTrustStore initializes the trust store from the pinned CA PEM blocks (or empty when unpinned)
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

	// If only ML-DSA-87 roots are pinned, Ed25519 is never trusted
	if t.pinned && len(t.ed25519) == 0 {
		t.retired = true
	}

	t.publishLocked()
	return t, nil
}

// trustsMLDSA87 reports whether the host trusts at least one ML-DSA-87 root
func (t *trustStore) trustsMLDSA87() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.mldsa87) > 0
}

// legacyRetired reports whether Ed25519 roots have been retired
func (t *trustStore) legacyRetired() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.retired
}

// apply updates the trusted roots from the CA bundles returned by the runtime
// sessionAlg is the algorithm of the runtime's TLS certificate on the session, and mainAlg is the algorithm of the main bundle
func (t *trustStore) apply(sessionAlg ca.Algorithm, mainAlg ca.Algorithm, main [][]byte, extra protocol.CryptoBundles) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	// Only an ML-DSA-87 session (or the unpinned dev mode) can update ML-DSA-87 roots or retire Ed25519
	pqAuthenticated := sessionAlg == ca.AlgorithmMLDSA87 || !t.pinned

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

	if pqAuthenticated && extra.RetireLegacy {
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

// retireLegacy drops the Ed25519 roots when reported over an ML-DSA-87 session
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

// verifyLeaf validates a newly issued workload certificate against the trusted roots, expected host ID, and submitted public key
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

	if len(roots) > 0 {
		pool := x509.NewCertPool()
		for _, r := range roots {
			pool.AddCert(r)
		}
		_, err = leaf.Verify(x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
		if err != nil {
			return fmt.Errorf("issued certificate does not chain to a trusted %s root: %w", alg, err)
		}
	} else if t.pinned {
		return fmt.Errorf("issued certificate uses %s, which the host does not trust", alg)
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
		return errors.New("issued certificate does not match the submitted public key")
	}
	return nil
}

// publishLocked updates the cert holder's root pool with the currently trusted roots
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

// parseBundle parses a slice of PEM-encoded root certificates and verifies that each is a CA certificate using alg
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
				return nil, fmt.Errorf("trust bundle for %s contains a certificate with a different algorithm", alg)
			}
			if !c.IsCA {
				return nil, errors.New("trust bundle contains a non-CA certificate")
			}
			out = append(out, c)
		}
	}
	return out, nil
}

// parseRootsPEM parses all CERTIFICATE PEM blocks in data, ignoring text outside PEM blocks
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
