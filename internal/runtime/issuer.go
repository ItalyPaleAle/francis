package runtime

import (
	"context"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/bootstrapauth"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/legacycrypto"
	"github.com/italypaleale/francis/internal/tls/ca"
	"github.com/italypaleale/francis/protocol"
)

// runtimeServerCertTTL is the lifetime of the runtime's own server and peer-client certificate, renewed automatically at its midpoint
const runtimeServerCertTTL = 24 * time.Hour

// cryptoFloorPollInterval is how often the runtime recomputes the cluster crypto floor
// A crashed host doesn't unregister, so without this the floor would wait for its registration to be garbage-collected or for the next registration
const cryptoFloorPollInterval = 10 * time.Second

// sessionErrorCryptoPolicy is sent when the runtime closes a host session that the raised crypto floor no longer allows, so the host reconnects under the new policy
const sessionErrorCryptoPolicy = 3

// errForceLegacyCrypto is returned when forceLegacyCrypto is set on a cluster that has already started switching to ML-DSA-87
var errForceLegacyCrypto = errors.New("forceLegacyCrypto is set, but the cluster crypto floor is already 2 or higher, so this runtime can't present Ed25519 credentials: unset forceLegacyCrypto, since a switch that already happened can't be reversed")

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
}

// CABundlePEM derives the cluster roots of both algorithms from the given runtime PSKs and returns them labeled, ML-DSA-87 first
// It backs the print-ca subcommand, so operators can pin the ML-DSA-87 roots out-of-band before the cluster switches to them
func CABundlePEM(psks ...[]byte) ([]LabeledRoot, error) {
	roots, err := cryptopolicy.DeriveRoots(psks)
	if err != nil {
		return nil, err
	}

	out := make([]LabeledRoot, 0, len(roots.MLDSA87)+len(roots.Ed25519))
	for _, alg := range []ca.Algorithm{ca.AlgorithmMLDSA87, ca.AlgorithmEd25519} {
		for _, p := range roots.BundlePEM(alg) {
			out = append(out, LabeledRoot{Algorithm: alg, PEM: p})
		}
	}
	return out, nil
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

// cryptoLevel returns the crypto level this runtime reports with its membership
func (rt *Runtime) cryptoLevel() components.CryptoLevel {
	return cryptopolicy.MemberLevel(rt.serverCertAlgorithm(), rt.forceLegacyCrypto)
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

// observeCryptoFloor records a floor read from the provider, applying the switch when it rose
func (rt *Runtime) observeCryptoFloor(floor components.CryptoLevel) {
	rt.floor.Observe(floor)
}

// onCryptoFloorRaised switches the runtime's credentials when the cluster crypto floor rises
// It is called by the floor tracker, in order, once per raise
func (rt *Runtime) onCryptoFloorRaised(floor components.CryptoLevel) {
	rt.metrics.recordCryptoFloor(floor)

	// A runtime with forceLegacyCrypto set must not keep running once the cluster has switched
	if rt.forceLegacyCrypto && floor >= components.CryptoLevelTrustPQ {
		select {
		case rt.cryptoFatal <- errForceLegacyCrypto:
		default:
		}
		return
	}

	rt.log.Info("Cluster crypto floor raised", slog.Int("floor", int(floor)))

	// From floor 2, present ML-DSA-87, which every live member can now verify
	if floor >= components.CryptoLevelTrustPQ && rt.serverCertAlgorithm() != ca.AlgorithmMLDSA87 {
		notAfter, err := rt.renewServerCert()
		if err != nil {
			rt.log.Error("Failed to switch the runtime certificate to ML-DSA-87; will retry at the next renewal", slog.Any("error", err))
		} else {
			rt.serverCertNotAfter.Store(notAfter.UnixMilli())
			rt.log.Info("Runtime certificate switched to ML-DSA-87")

			// Report the new level right away, since it's what lets the floor reach 3
			select {
			case rt.membershipNow <- struct{}{}:
			default:
			}
		}
	}

	// From floor 3, stop trusting Ed25519 and close the connections still authenticated with it, so they reconnect under the strict policy
	if floor >= components.CryptoLevelPQ {
		rt.certHolder.SetRoots(rt.roots.Pool(floor))
		rt.closeLegacySessions()
		rt.peers.DropSessions()
		rt.log.Info("Ed25519 credentials retired")
	}
}

// closeLegacySessions closes the host sessions that run protocol v1 or authenticated with Ed25519
func (rt *Runtime) closeLegacySessions() {
	for _, c := range rt.hosts.All() {
		if c.protocolVersion >= protocol.ProtocolVersionV2 && c.peerAlgorithm == ca.AlgorithmMLDSA87 {
			continue
		}
		rt.log.Info("Closing a host session authenticated with Ed25519 after the cluster retired it", slog.String("hostId", c.hostID))
		c.close(sessionErrorCryptoPolicy, "the cluster retired Ed25519 credentials")
	}
}

// runCryptoFloor recomputes the cluster crypto floor periodically and stops the runtime when it can't follow it
func (rt *Runtime) runCryptoFloor(ctx context.Context) error {
	ticker := rt.clock.NewTicker(rt.cryptoFloorPollInterval)
	defer ticker.Stop()

	for {
		select {
		case err := <-rt.cryptoFatal:
			return err
		case <-ticker.C():
			rCtx, cancel := context.WithTimeout(ctx, rt.providerRequestTimeout)
			floor, err := rt.provider.RaiseCryptoFloor(rCtx)
			cancel()
			if err != nil {
				rt.log.WarnContext(ctx, "Failed to recompute the cluster crypto floor", slog.Any("error", err))
				continue
			}
			rt.observeCryptoFloor(floor)
		case <-ctx.Done():
			return nil
		}
	}
}

// bundles returns the main trust bundle and the crypto bundles for a session of the given version
func (rt *Runtime) bundles(version uint16) ([][]byte, protocol.CryptoBundles) {
	floor := rt.floor.Get()
	extra := protocol.CryptoBundles{CryptoFloor: int(floor)}

	// A v1 session carries the Ed25519 roots in the main bundle, so original binaries keep parsing it, and the ML-DSA-87 roots beside it
	if version < protocol.ProtocolVersionV2 {
		extra.PQCABundlePEM = rt.roots.BundlePEM(ca.AlgorithmMLDSA87)
		return rt.roots.BundlePEM(ca.AlgorithmEd25519), extra
	}

	// A v2 session carries the ML-DSA-87 roots in the main bundle, and the Ed25519 roots until the cluster retires them
	if floor >= components.CryptoLevelPQ {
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

// hostCryptoLevel returns the level to record for a host, from the level it reported and the version of its session
// A host on a v1 session presents Ed25519, so it can't be at level 3, and one on a v2 session presents ML-DSA-87, so it's at level 3
func hostCryptoLevel(reported int, version uint16) components.CryptoLevel {
	if version >= protocol.ProtocolVersionV2 {
		return components.CryptoLevelPQ
	}
	return min(components.CryptoLevel(reported).Normalize(), components.CryptoLevelTrustPQ)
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
