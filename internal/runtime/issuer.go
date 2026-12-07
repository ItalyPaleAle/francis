package runtime

import (
	"bytes"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/legacycrypto"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/protocol"
)

// runtimeServerCertTTL is the lifetime of the runtime's own server and peer-client certificate, renewed automatically at its midpoint
const runtimeServerCertTTL = 24 * time.Hour

// errForceLegacyCrypto is returned when forceLegacyCrypto is enabled on a cluster whose feature floor is already above the baseline level 0
var errForceLegacyCrypto = errors.New("forceLegacyCrypto is enabled, but the cluster feature floor is already 1 or higher (unset forceLegacyCrypto to use ML-DSA-87 credentials)")

// resolveBootstrap validates that exactly one host bootstrap method is configured and builds the PSK validator when that method is selected
// The JWT validator is built later in Run so its refresh goroutine is bound to the run context
func resolveBootstrap(options *runtimeOptions) (method string, psk *bootstrapauth.PSK, err error) {
	hasPSK := len(options.hostBootstrapPSK) > 0
	hasJWT := options.hostBootstrapJWT != nil
	switch {
	case hasPSK && hasJWT:
		return "", nil, errors.New("only one host bootstrap method may be configured")
	case hasPSK:
		psk, err = bootstrapauth.NewPSK(options.hostBootstrapPSK)
		if err != nil {
			return "", nil, fmt.Errorf("invalid host bootstrap PSK: %w", err)
		}
		return bootstrapauth.MethodPSK, psk, nil
	case hasJWT:
		return bootstrapauth.MethodJWT, nil, nil
	default:
		return "", nil, errors.New("a host bootstrap method is required: configure either a host PSK or JWT")
	}
}

// LabeledRoot is a cluster root certificate with its algorithm, as printed by the print-ca subcommand
type LabeledRoot struct {
	Algorithm ca.Algorithm
	PEM       []byte
	// Fingerprint is the certificate's SHA-256 fingerprint, in the format openssl x509 -fingerprint -sha256 prints
	Fingerprint string
	// Primary is true for the root derived from the first runtime PSK, which issues new certificates of its algorithm
	Primary bool
}

// CABundlePEM derives the cluster roots of both algorithms from the given runtime PSKs and returns them labeled, ML-DSA-87 first
// It backs the print-ca subcommand, so operators can pin the ML-DSA-87 roots out-of-band before the cluster switches to them
func CABundlePEM(psks ...[]byte) ([]LabeledRoot, error) {
	roots, err := cryptopolicy.DeriveRoots(psks)
	if err != nil {
		return nil, err
	}
	return labelRoots(roots), nil
}

// labelRoots lists the roots of both algorithms, ML-DSA-87 first and each algorithm's primary root first
// print-ca and the management API both list the roots this way, so they show the same roots in the same order
func labelRoots(roots *cryptopolicy.Roots) []LabeledRoot {
	out := make([]LabeledRoot, 0, len(roots.MLDSA87)+len(roots.Ed25519))
	for _, alg := range []ca.Algorithm{ca.AlgorithmMLDSA87, ca.AlgorithmEd25519} {
		for i, c := range roots.CAs(alg) {
			out = append(out, LabeledRoot{
				Algorithm:   alg,
				PEM:         c.CertPEM(),
				Fingerprint: c.Fingerprint(),
				Primary:     i == 0,
			})
		}
	}
	return out
}

// FormatCABundle returns roots as a PEM bundle, each preceded by a comment line with its algorithm and fingerprint, which PEM parsers ignore
// It's the output of print-ca, and the bundle the management API offers to pin
func FormatCABundle(roots []LabeledRoot) []byte {
	var b bytes.Buffer
	for _, r := range roots {
		fmt.Fprintf(&b, "# %s, SHA-256 fingerprint %s\n", r.Algorithm, r.Fingerprint)
		b.Write(r.PEM)
	}
	return b.Bytes()
}

// mintServerCert generates a key pair of the given algorithm for the runtime server and signs a workload certificate for it with that algorithm's primary CA
func mintServerCert(roots *cryptopolicy.Roots, alg ca.Algorithm, runtimeID string, now time.Time) (*tls.Certificate, time.Time, error) {
	priv, err := ca.GenerateKey(alg)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("failed to generate runtime key: %w", err)
	}

	der, err := roots.Primary(alg).IssueWorkloadCert(ca.RuntimeURI(runtimeID), priv.Public(), runtimeServerCertTTL)
	if err != nil {
		return nil, time.Time{}, err
	}

	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("failed to parse runtime certificate: %w", err)
	}

	return &tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
		Leaf:        leaf,
	}, now.Add(runtimeServerCertTTL), nil
}

// presentedAlgorithm returns the algorithm of the credentials this runtime presents at the current floor
func (rt *Runtime) presentedAlgorithm() ca.Algorithm {
	return cryptopolicy.PresentedAlgorithm(rt.floor.Get(), rt.forceLegacyCrypto)
}

// serverCertAlgorithm returns the algorithm of the certificate the runtime presents right now
func (rt *Runtime) serverCertAlgorithm() ca.Algorithm {
	cert := rt.certHolder.Certificate()
	if cert == nil || cert.Leaf == nil {
		return ca.AlgorithmEd25519
	}

	alg, err := ca.CertAlgorithm(cert.Leaf)
	if err != nil {
		return ca.AlgorithmEd25519
	}

	return alg
}

// renewServerCert mints a server certificate for the algorithm the current floor calls for and installs it, returning its expiry
// The lock keeps the periodic renewal and a floor raise from installing certificates out of order
func (rt *Runtime) renewServerCert() (time.Time, error) {
	rt.serverCertMu.Lock()
	defer rt.serverCertMu.Unlock()

	cert, notAfter, err := mintServerCert(rt.roots, rt.presentedAlgorithm(), rt.runtimeID, rt.clock.Now())
	if err != nil {
		return time.Time{}, err
	}
	rt.certHolder.SetCertificate(cert)
	return notAfter, nil
}

// applyCryptoFloor updates the runtime's server certificate and trusted roots when the cluster feature floor increases
func (rt *Runtime) applyCryptoFloor(floor components.FeatureLevel) {
	// Once the floor reaches TrustPQ, switch the runtime certificate to ML-DSA-87
	if floor >= featurelevels.TrustPQ() && rt.presentedAlgorithm() == ca.AlgorithmMLDSA87 && rt.serverCertAlgorithm() != ca.AlgorithmMLDSA87 {
		notAfter, err := rt.renewServerCert()
		if err != nil {
			rt.log.Error("Failed to switch runtime certificate to ML-DSA-87 - will retry at next renewal", slog.Any("error", err))
		} else {
			rt.serverCertNotAfter.Store(notAfter.UnixMilli())
			rt.log.Info("Runtime certificate switched to ML-DSA-87")

			// Trigger an immediate membership renewal so the runtime's new feature level is recorded
			select {
			case rt.membershipNow <- struct{}{}:
			default:
			}
		}
	}

	// Once the floor reaches PQ, stop trusting Ed25519 and close any remaining Ed25519 sessions
	if floor >= featurelevels.PQ() {
		rt.certHolder.SetRoots(rt.roots.Pool(floor))
		rt.closeLegacySessions()
		rt.peers.DropSessions()
		rt.log.Info("Ed25519 credentials retired")
	}
}

// closeLegacySessions closes any host sessions using protocol v1 or Ed25519 certificates
func (rt *Runtime) closeLegacySessions() {
	for _, c := range rt.hosts.All() {
		if c.protocolVersion >= protocol.ProtocolVersionV2 && c.peerAlgorithm == ca.AlgorithmMLDSA87 {
			continue
		}

		rt.log.Info("Closing legacy Ed25519 host session", slog.String("hostId", c.hostID))
		c.close(sessionErrorFeatureFloor, "Ed25519 credentials retired")
	}
}

// bundles returns the main CA bundle and supplemental CryptoBundles for a session at the given protocol version and feature floor
func (rt *Runtime) bundles(version uint16, floor components.FeatureLevel) ([][]byte, protocol.CryptoBundles) {
	var extra protocol.CryptoBundles

	// Protocol v1 sessions receive Ed25519 roots in the main bundle and ML-DSA-87 roots in PQCABundlePEM
	if version < protocol.ProtocolVersionV2 {
		extra.PQCABundlePEM = rt.roots.BundlePEM(ca.AlgorithmMLDSA87)
		return rt.roots.BundlePEM(ca.AlgorithmEd25519), extra
	}

	// Protocol v2 sessions receive ML-DSA-87 roots in the main bundle and Ed25519 roots in LegacyCABundlePEM until the floor reaches PQ
	if floor >= featurelevels.PQ() {
		extra.RetireLegacy = true
	} else {
		extra.LegacyCABundlePEM = rt.roots.BundlePEM(ca.AlgorithmEd25519)
	}
	return rt.roots.BundlePEM(ca.AlgorithmMLDSA87), extra
}

// parseWorkloadKey decodes a host's workload key in the encoding of the given protocol version
func parseWorkloadKey(version uint16, raw []byte) (crypto.PublicKey, error) {
	if len(raw) == 0 {
		return nil, errors.New("workload public key is required")
	}
	if version >= protocol.ProtocolVersionV2 {
		return ca.ParseWorkloadKey(raw)
	}
	return legacycrypto.ParseWorkloadKeyV1(raw)
}

// verifyJWTProof verifies the JWT bootstrap proof in the format of the given protocol version
func verifyJWTProof(version uint16, rawKey []byte, cb []byte, token string, proof []byte) bool {
	if version < protocol.ProtocolVersionV2 {
		return legacycrypto.VerifyJWTChannelBindingV1(rawKey, cb, token, proof)
	}

	pub, err := ca.ParseWorkloadKey(rawKey)
	if err != nil {
		return false
	}
	return bootstrapauth.VerifyJWTChannelBinding(pub, rawKey, cb, token, proof)
}

// issueWorkloadCert signs a workload certificate for a host with the given public key, using the primary CA of the key's algorithm
func (rt *Runtime) issueWorkloadCert(hostID string, pub crypto.PublicKey) (der []byte, notAfter time.Time, err error) {
	alg, err := ca.AlgorithmOf(pub)
	if err != nil {
		return nil, time.Time{}, err
	}

	// The reported expiry mirrors the template the CA uses, so the host can schedule renewal off it
	notAfter = time.Now().Add(rt.workloadCertTTL)
	der, err = rt.roots.Primary(alg).IssueWorkloadCert(ca.HostURI(hostID), pub, rt.workloadCertTTL)
	if err != nil {
		return nil, time.Time{}, err
	}
	return der, notAfter, nil
}

// hostFeatureLevel returns the effective feature level for a host, capping v1 sessions at the TrustPQ level
func hostFeatureLevel(reported int, version uint16) components.FeatureLevel {
	level := components.FeatureLevel(reported).Normalize()
	if version < protocol.ProtocolVersionV2 {
		level = min(level, featurelevels.TrustPQ())
	}
	return level
}

// belowFloorHint returns remediation guidance for a host rejected because its feature level is below the cluster floor
func belowFloorHint(level components.FeatureLevel) string {
	if level < featurelevels.PQ() {
		return "upgrade Francis, pin the ML-DSA-87 root (see print-ca), and unset forceLegacyCrypto"
	}

	return "upgrade Francis"
}

// verifyHostClientCert validates the client certificate presented on an mTLS reconnect and returns the host ID from its SPIFFE identity
func (rt *Runtime) verifyHostClientCert(c *hostConn) (string, error) {
	state := c.session.SessionState().ConnectionState.TLS
	return rt.verifyHostTLSState(&state)
}

// hasValidHostTLS reports whether the HTTP/3 connection already presented a valid cluster-CA host client certificate during the TLS handshake
func (rt *Runtime) hasValidHostTLS(state *tls.ConnectionState) bool {
	if state == nil {
		return false
	}

	_, err := rt.verifyHostTLSState(state)
	return err == nil
}

func (rt *Runtime) verifyHostTLSState(state *tls.ConnectionState) (string, error) {
	if len(state.PeerCertificates) == 0 {
		return "", errors.New("no client certificate presented")
	}

	// Verify the leaf chains to one of the trust anchors the current floor allows, which may include the old CA during a root rotation
	leaf := state.PeerCertificates[0]
	_, err := leaf.Verify(x509.VerifyOptions{
		Roots:     rt.certHolder.Roots(),
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	if err != nil {
		return "", fmt.Errorf("client certificate verification failed: %w", err)
	}

	// The identity must be a host, and we return the host ID portion to drive reattachment
	id, err := ca.SPIFFEIDFromCert(leaf)
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(id.Path, ca.HostPrefix) {
		return "", fmt.Errorf("client identity %q is not a host", id.String())
	}
	return strings.TrimPrefix(id.Path, ca.HostPrefix), nil
}
