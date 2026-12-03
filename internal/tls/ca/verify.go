package ca

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// HostPrefix is the SPIFFE path prefix for host identities
const (
	HostPrefix = "/host/"

	// RuntimePrefix is the SPIFFE path prefix for runtime identities
	RuntimePrefix = "/runtime/"
)

// NewCertPool builds an x509.CertPool from a CA bundle, which may contain more than one anchor during a root rotation
func NewCertPool(cas []*CA) *x509.CertPool {
	pool := x509.NewCertPool()
	for _, c := range cas {
		pool.AddCert(c.cert)
	}
	return pool
}

// PoolFromPEM builds an x509.CertPool from PEM-encoded CA certificates, used by hosts to turn the trust bundle the runtime sends, or a pinned bundle, into a trust pool
func PoolFromPEM(pems [][]byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	for _, p := range pems {
		if !pool.AppendCertsFromPEM(p) {
			return nil, errors.New("failed to parse CA certificate PEM")
		}
	}
	return pool, nil
}

// HostIDFromCert returns the host identity carried by a peer certificate's SPIFFE ID
// It errors when the certificate has no SPIFFE host identity, so a caller can reject a non-host peer
func HostIDFromCert(cert *x509.Certificate) (string, error) {
	return idFromCert(cert, HostPrefix, "host")
}

// RuntimeIDFromCert returns the runtime identity carried by a peer certificate's SPIFFE ID
// It errors when the certificate has no SPIFFE runtime identity, so a caller can reject a non-runtime peer
func RuntimeIDFromCert(cert *x509.Certificate) (string, error) {
	return idFromCert(cert, RuntimePrefix, "runtime")
}

// idFromCert returns the identity in the given SPIFFE namespace carried by a certificate
func idFromCert(cert *x509.Certificate, prefix string, kind string) (string, error) {
	id, err := SPIFFEIDFromCert(cert)
	if err != nil {
		return "", err
	}

	if !strings.HasPrefix(id.Path, prefix) {
		return "", fmt.Errorf("peer SPIFFE identity %q is not a %s identity", id.String(), kind)
	}

	rawID := strings.TrimPrefix(id.Path, prefix)
	if rawID == "" || strings.ContainsRune(rawID, '/') {
		return "", fmt.Errorf("peer SPIFFE identity %q has an invalid %s ID segment", id.String(), kind)
	}

	return rawID, nil
}

// SPIFFEIDFromCert extracts and validates the single spiffe:// URI SAN from a certificate
func SPIFFEIDFromCert(cert *x509.Certificate) (found *url.URL, err error) {
	for _, u := range cert.URIs {
		if u.Scheme != "spiffe" {
			continue
		}
		if found != nil {
			return nil, errors.New("certificate has multiple SPIFFE URIs")
		}
		found = u
	}

	if found == nil {
		return nil, errors.New("certificate has no SPIFFE URI")
	}

	err = validateSPIFFEURI(found)
	if err != nil {
		return nil, err
	}

	return found, nil
}

// VerifyPeerSPIFFE returns a tls.Config.VerifyPeerCertificate function that verifies the peer chain against the current trust anchors and asserts the leaf SPIFFE identity
// The roots are read through rootsFn on every handshake so a root rotation can swap the trust bundle without rebuilding any tls.Config
// wantPrefix restricts the identity to a namespace, and expectedID, when it returns a non-empty value, pins the identity to one specific peer chosen by placement
func VerifyPeerSPIFFE(rootsFn func() *x509.CertPool, wantPrefix string, expectedID func() string) func([][]byte, [][]*x509.Certificate) error {
	return func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return errors.New("peer presented no certificate")
		}

		// Parse the leaf and any intermediates ourselves because this verifier runs with InsecureSkipVerify, which leaves verifiedChains empty
		leaf, err := x509.ParseCertificate(rawCerts[0])
		if err != nil {
			return fmt.Errorf("failed to parse peer leaf certificate: %w", err)
		}
		intermediates := x509.NewCertPool()
		for _, raw := range rawCerts[1:] {
			ic, err := x509.ParseCertificate(raw)
			if err != nil {
				return fmt.Errorf("failed to parse peer intermediate certificate: %w", err)
			}
			intermediates.AddCert(ic)
		}

		// Verify the chain against the live trust anchors, which may include both the old and new CA during a root rotation
		opts := x509.VerifyOptions{
			Roots:         rootsFn(),
			Intermediates: intermediates,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		_, err = leaf.Verify(opts)
		if err != nil {
			return fmt.Errorf("peer certificate verification failed: %w", err)
		}

		// Assert the SPIFFE identity is in the expected namespace
		id, err := SPIFFEIDFromCert(leaf)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(id.Path, wantPrefix) {
			return fmt.Errorf("peer SPIFFE identity %q is not in namespace %q", id.String(), wantPrefix)
		}

		// Optionally pin the identity to the exact peer placement told us to dial, which stops a different valid host from impersonating the target
		if expectedID != nil {
			want := expectedID()
			if want != "" && id.Path != wantPrefix+want {
				return fmt.Errorf("peer SPIFFE identity %q does not match expected %q", id.String(), wantPrefix+want)
			}
		}

		return nil
	}
}

// VerifyConnectionSPIFFE returns a tls.Config.VerifyConnection function that performs the checks of VerifyPeerSPIFFE on the certificates of a finished handshake
// Unlike VerifyPeerCertificate, Go runs VerifyConnection on resumed connections too, so a resumed session can never skip it
func VerifyConnectionSPIFFE(rootsFn func() *x509.CertPool, wantPrefix string, expectedID func() string) func(tls.ConnectionState) error {
	verify := VerifyPeerSPIFFE(rootsFn, wantPrefix, expectedID)
	return func(cs tls.ConnectionState) error {
		raw := make([][]byte, len(cs.PeerCertificates))
		for i, c := range cs.PeerCertificates {
			raw[i] = c.Raw
		}
		return verify(raw, nil)
	}
}
