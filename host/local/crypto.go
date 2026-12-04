package local

import (
	"crypto/tls"
	"errors"
	"log/slog"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/tls/ca"
)

// errForceLegacyCrypto is returned when the cluster feature floor reached the switch to ML-DSA-87 while forceLegacyCrypto is set
var errForceLegacyCrypto = errors.New("forceLegacyCrypto is set, but the cluster feature floor is 2 or higher, so the cluster has started switching to ML-DSA-87 and this host can't keep presenting Ed25519 credentials: unset forceLegacyCrypto, since a switch that already happened can't be reversed")

// presentedAlgorithm returns the algorithm of the credentials this host presents
// Before the host has a certificate, which it issues itself right after registering, it's the algorithm the current floor calls for, so the host registers at the level it's about to present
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

// applyCryptoFloor switches this host's credentials as the cluster feature floor reaches the levels of the switch to ML-DSA-87
// It is subscribed to the floor tracker, which calls it in order once per raise
func (h *Host) applyCryptoFloor(floor components.FeatureLevel) {
	log := h.logger()

	// From floor 2, present ML-DSA-87, which every live member can now verify
	// Before registration there's no host ID yet, and the first certificate is issued with the right algorithm then
	if floor >= components.FeatureLevelTrustPQ && h.HostID() != "" {
		notAfter, err := h.issueSelfCert()
		if err != nil {
			log.Error("Failed to switch the host certificate to ML-DSA-87; will retry at the next renewal", slog.Any("error", err))
		} else if !notAfter.IsZero() {
			log.Info("Host certificate switched to ML-DSA-87")
		}
	}

	// From floor 3, stop trusting Ed25519 and drop the pooled connections that may still be authenticated with it
	if floor >= components.FeatureLevelPQ {
		h.holder.SetRoots(h.roots.Pool(floor))
		h.peerClient.DropSessions()
		log.Info("Ed25519 credentials retired")
	}
}
