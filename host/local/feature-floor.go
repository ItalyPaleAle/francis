package local

import (
	"context"
	"log/slog"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
)

// featureLevel returns the feature level this host reports: the latest level it supports, lowered to the limit of each feature
func (h *Host) featureLevel() components.FeatureLevel {
	return featurelevel.Report(
		cryptopolicy.LevelLimit(h.presentedAlgorithm(), h.forceLegacyCrypto),
	)
}

// checkFloorReachable returns an error when the floor is above the highest level this host can reach, so it can't follow the cluster
func (h *Host) checkFloorReachable(floor components.FeatureLevel) error {
	err := featurelevel.CheckReachable(floor, cryptopolicy.ReachableLevel(h.forceLegacyCrypto))
	if err != nil && h.forceLegacyCrypto {
		return errForceLegacyCrypto
	}
	return err
}

// followFeatureFloor records a floor read from the provider, which notifies the floor's subscribers when it rose
// It returns an error, and leaves the floor alone, when this host can't reach the floor
func (h *Host) followFeatureFloor(floor components.FeatureLevel) error {
	err := h.checkFloorReachable(floor)
	if err != nil {
		return err
	}
	h.floor.Observe(floor)
	return nil
}

// refreshFeatureFloor recomputes the cluster feature floor and follows it, stopping the host when it can't
func (h *Host) refreshFeatureFloor(ctx context.Context) {
	rCtx, cancel := context.WithTimeout(ctx, h.providerRequestTimeout)
	floor, err := h.actorProvider.RaiseFeatureFloor(rCtx)
	cancel()
	if err != nil {
		h.log.WarnContext(ctx, "Failed to recompute the cluster feature floor", slog.Any("error", err))
		return
	}

	// A floor this host can't reach means it can't keep using the features the rest of the cluster relies on, so it stops
	err = h.followFeatureFloor(floor)
	if err != nil {
		select {
		case h.floorFatal <- err:
		default:
		}
	}
}

// onFeatureFloorRaised logs a raise of the cluster feature floor
// It is subscribed to the floor tracker before the features that react to the raise, so the log comes first
func (h *Host) onFeatureFloorRaised(floor components.FeatureLevel) {
	h.logger().Info("Cluster feature floor raised", slog.Int("floor", int(floor)))
}

// watchFloorFatal stops the host when it can no longer follow the cluster feature floor
func (h *Host) watchFloorFatal(ctx context.Context) error {
	select {
	case err := <-h.floorFatal:
		return err
	case <-ctx.Done():
		return nil
	}
}

// logger returns the host's logger, which carries the host ID once the host registered
func (h *Host) logger() *slog.Logger {
	if h.log == nil {
		return h.logSource
	}
	return h.log
}
