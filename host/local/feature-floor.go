package local

import (
	"context"
	"log/slog"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
)

// featureLevel returns the feature level this host reports
func (h *Host) featureLevel() components.FeatureLevel {
	return featurelevel.Report(
		cryptopolicy.LevelLimit(h.presentedAlgorithm(), h.forceLegacyCrypto),
	)
}

// checkFloorReachable returns an error if floor exceeds the highest level this host can support
func (h *Host) checkFloorReachable(floor components.FeatureLevel) error {
	err := featurelevel.CheckReachable(floor, cryptopolicy.ReachableLevel(h.forceLegacyCrypto))
	if err != nil && h.forceLegacyCrypto {
		return errForceLegacyCrypto
	}
	return err
}

// followFeatureFloor updates the observed cluster feature floor, or returns an error if the floor exceeds what this host supports
func (h *Host) followFeatureFloor(floor components.FeatureLevel) error {
	err := h.checkFloorReachable(floor)
	if err != nil {
		return err
	}
	h.floor.Observe(floor)
	return nil
}

// refreshFeatureFloor recomputes the cluster feature floor and stops the host if the floor exceeds what this host supports
func (h *Host) refreshFeatureFloor(ctx context.Context) {
	rCtx, cancel := context.WithTimeout(ctx, h.providerRequestTimeout)
	floor, err := h.actorProvider.RaiseFeatureFloor(rCtx)
	cancel()
	if err != nil {
		h.log.WarnContext(ctx, "Failed to recompute the cluster feature floor", slog.Any("error", err))
		return
	}

	err = h.followFeatureFloor(floor)
	if err != nil {
		select {
		case h.floorFatal <- err:
		default:
		}
	}
}

// onFeatureFloorRaised logs when the cluster feature floor increases
func (h *Host) onFeatureFloorRaised(floor components.FeatureLevel) {
	h.logger().Info("Cluster feature floor raised", slog.Int("floor", int(floor)))
}

// watchFloorFatal stops the host if the cluster feature floor exceeds what this host supports
func (h *Host) watchFloorFatal(ctx context.Context) error {
	select {
	case err := <-h.floorFatal:
		return err
	case <-ctx.Done():
		return nil
	}
}

// logger returns the host's logger, falling back to logSource before registration
func (h *Host) logger() *slog.Logger {
	if h.log == nil {
		return h.logSource
	}
	return h.log
}
