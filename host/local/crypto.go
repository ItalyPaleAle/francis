package local

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/tls/ca"
)

// errForceLegacyCrypto is returned when the cluster crypto floor rises while forceLegacyCrypto is set, which only an administrator raising the floor by hand can cause
var errForceLegacyCrypto = errors.New("forceLegacyCrypto is set, but the cluster crypto floor rose to 2 or higher, so this host can't keep presenting Ed25519 credentials: unset forceLegacyCrypto")

// cryptoLevel returns the crypto level this host reports
// A local host derives both roots from the PSKs, so it trusts ML-DSA-87 and is at level 2 until it presents ML-DSA-87 itself
func (h *Host) cryptoLevel() components.CryptoLevel {
	alg := ca.AlgorithmEd25519
	var cert *tls.Certificate
	if h.holder != nil {
		cert = h.holder.Certificate()
	}
	if cert != nil && cert.Leaf != nil {
		certAlg, err := ca.CertAlgorithm(cert.Leaf)
		if err == nil {
			alg = certAlg
		}
	}
	return cryptopolicy.MemberLevel(alg, h.forceLegacyCrypto)
}

// refreshCryptoFloor recomputes the cluster crypto floor and follows it
func (h *Host) refreshCryptoFloor(ctx context.Context) {
	rCtx, cancel := context.WithTimeout(ctx, h.providerRequestTimeout)
	floor, err := h.actorProvider.RaiseCryptoFloor(rCtx)
	cancel()
	if err != nil {
		h.log.WarnContext(ctx, "Failed to recompute the cluster crypto floor", slog.Any("error", err))
		return
	}

	// A host with forceLegacyCrypto set holds the floor at 1, so a higher floor means an administrator raised it by hand
	if h.forceLegacyCrypto {
		if floor >= components.CryptoLevelTrustPQ {
			select {
			case h.cryptoFatal <- errForceLegacyCrypto:
			default:
			}
		}
		return
	}

	h.floor.Observe(floor)
}

// onCryptoFloorRaised switches this host's credentials when the cluster crypto floor rises
func (h *Host) onCryptoFloorRaised(floor components.CryptoLevel) {
	log := h.log
	if log == nil {
		log = h.logSource
	}
	log.Info("Cluster crypto floor raised", slog.Int("floor", int(floor)))

	// From floor 2, present ML-DSA-87, which every live member can now verify
	// Before registration there's no host ID yet, and the first certificate is issued with the right algorithm then
	if floor >= components.CryptoLevelTrustPQ && h.HostID() != "" {
		notAfter, err := h.issueSelfCert()
		if err != nil {
			log.Error("Failed to switch the host certificate to ML-DSA-87; will retry at the next renewal", slog.Any("error", err))
		} else if !notAfter.IsZero() {
			log.Info("Host certificate switched to ML-DSA-87")
		}
	}

	// From floor 3, stop trusting Ed25519 and drop the pooled connections that may still be authenticated with it
	if floor >= components.CryptoLevelPQ {
		h.holder.SetRoots(h.roots.Pool(floor))
		h.peerClient.DropSessions()
		log.Info("Ed25519 credentials retired")
	}
}

// watchCryptoFatal stops the host when it can no longer follow the cluster crypto floor
func (h *Host) watchCryptoFatal(ctx context.Context) error {
	select {
	case err := <-h.cryptoFatal:
		return err
	case <-ctx.Done():
		return nil
	}
}
