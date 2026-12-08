package local

import (
	"crypto/tls"
	"errors"
	"log/slog"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/tls/ca"
)

// errForceLegacyCrypto is returned when forceLegacyCrypto is enabled on a cluster whose feature floor is already above the baseline level 0
var errForceLegacyCrypto = errors.New("forceLegacyCrypto is enabled, but the cluster feature floor is already 1 or higher (unset forceLegacyCrypto to use ML-DSA-87 credentials)")

// presentedAlgorithm returns the certificate algorithm this host currently presents (or will present once registered)
func (h *Host) presentedAlgorithm() ca.Algorithm {
	var cert *tls.Certificate
	if h.holder != nil {
		cert = h.holder.Certificate()
	}
	if cert != nil && cert.Leaf != nil {
		alg, err := ca.CertAlgorithm(cert.Leaf)
		if err == nil {
			return alg
		}
	}

	return cryptopolicy.PresentedAlgorithm(h.floor.Get(), h.forceLegacyCrypto)
}

// applyCryptoFloor updates this host's certificate and trusted roots when the cluster feature floor increases
func (h *Host) applyCryptoFloor(floor components.FeatureLevel) {
	log := h.logger()

	// Once the floor reaches TrustPQ, reissue the host certificate with ML-DSA-87
	if floor >= featurelevels.TrustPQ() && h.HostID() != "" {
		notAfter, err := h.issueSelfCert()
		if err != nil {
			log.Error("Failed to switch host certificate to ML-DSA-87 - will retry at next renewal", slog.Any("error", err))
		} else if !notAfter.IsZero() {
			log.Info("Host certificate switched to ML-DSA-87")
		}
	}

	// Once the floor reaches PQ, stop trusting Ed25519 roots and retire pooled peer sessions that may use Ed25519
	if floor >= featurelevels.PQ() {
		h.holder.SetRoots(h.roots.Pool(floor))
		h.peerClient.RetireSessions()
		log.Info("Ed25519 credentials retired")
	}
}
