package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/cryptopolicy"
	"github.com/italypaleale/francis/internal/featurelevel"
)

// featureFloorPollInterval is how often the runtime recomputes the cluster feature floor
// A crashed host doesn't unregister, so without this the floor would wait for its registration to be garbage-collected or for the next registration
const featureFloorPollInterval = 10 * time.Second

// sessionErrorFeatureFloor is sent when the runtime closes a host session that the raised feature floor no longer allows, so the host reconnects under the new rules
const sessionErrorFeatureFloor = 3

// featureLevel returns the feature level this runtime reports with its membership: the latest level it supports, lowered to the limit of each feature
func (rt *Runtime) featureLevel() components.FeatureLevel {
	return featurelevel.Report(
		cryptopolicy.LevelLimit(rt.serverCertAlgorithm(), rt.forceLegacyCrypto),
	)
}

// checkFloorReachable returns an error when the floor is above the highest level this runtime can reach, so it can't follow the cluster
func (rt *Runtime) checkFloorReachable(floor components.FeatureLevel) error {
	err := featurelevel.CheckReachable(floor, cryptopolicy.ReachableLevel(rt.forceLegacyCrypto))
	if err != nil && rt.forceLegacyCrypto {
		return errForceLegacyCrypto
	}
	return err
}

// observeFeatureFloor records a floor read from the provider, which notifies the floor's subscribers when it rose
// A floor this runtime can't reach stops the runtime instead, since running without the features the rest of the cluster relies on would break it
func (rt *Runtime) observeFeatureFloor(floor components.FeatureLevel) {
	err := rt.checkFloorReachable(floor)
	if err != nil {
		select {
		case rt.floorFatal <- err:
		default:
		}
		return
	}

	rt.floor.Observe(floor)
}

// onFeatureFloorRaised records a raise of the cluster feature floor
// It is subscribed to the floor tracker before the features that react to the raise, so the log and the metric come first
func (rt *Runtime) onFeatureFloorRaised(floor components.FeatureLevel) {
	rt.metrics.recordFeatureFloor(floor)
	rt.log.Info("Cluster feature floor raised", slog.Int("floor", int(floor)))
}

// raiseFeatureFloor asks the provider to recompute the cluster feature floor and returns it
func (rt *Runtime) raiseFeatureFloor(ctx context.Context) (components.FeatureLevel, error) {
	rCtx, cancel := context.WithTimeout(ctx, rt.providerRequestTimeout)
	defer cancel()
	return rt.provider.RaiseFeatureFloor(rCtx)
}

// initFeatureFloor records this replica's membership and follows the cluster feature floor before the runtime serves anything
// The membership comes first, so a replica that holds the floor back, such as one with forceLegacyCrypto set, counts before the floor is computed
func (rt *Runtime) initFeatureFloor(ctx context.Context) error {
	address := rt.advertisedAddress(ctx)
	reported := rt.featureLevel()
	err := rt.registerMembership(ctx, address)
	if err != nil && !errors.Is(err, components.ErrRuntimeIDInUse) {
		return fmt.Errorf("failed to register runtime membership: %w", err)
	}

	floor, err := rt.raiseFeatureFloor(ctx)
	if err != nil {
		return fmt.Errorf("failed to read the cluster feature floor: %w", err)
	}

	// A runtime that can't reach the floor can't join, and it removes its membership so it doesn't hold the floor back
	err = rt.checkFloorReachable(floor)
	if err != nil {
		uCtx, uCancel := context.WithTimeout(context.WithoutCancel(ctx), rt.providerRequestTimeout)
		_ = rt.provider.UnregisterRuntime(uCtx, rt.runtimeID, address)
		uCancel()
		return err
	}
	rt.metrics.recordFeatureFloor(floor)

	// Follow the floor, and each time that raises this runtime's own level, report the new level and recompute
	// Some features raise a member's level once the floor reaches them, so a new cluster climbs to the latest level here without waiting for the next poll
	for {
		rt.observeFeatureFloor(floor)
		level := rt.featureLevel()
		if level <= reported {
			break
		}
		reported = level

		err = rt.registerMembership(ctx, address)
		if err != nil && !errors.Is(err, components.ErrRuntimeIDInUse) {
			rt.log.WarnContext(ctx, "Failed to renew runtime membership", slog.Any("error", err))
			break
		}
		floor, err = rt.raiseFeatureFloor(ctx)
		if err != nil {
			rt.log.WarnContext(ctx, "Failed to recompute the cluster feature floor", slog.Any("error", err))
			break
		}
	}

	rt.log.InfoContext(ctx, "Following the cluster feature floor",
		slog.Int("floor", int(rt.floor.Get())),
		slog.Int("level", int(rt.featureLevel())),
	)
	return nil
}

// runFeatureFloor recomputes the cluster feature floor periodically and stops the runtime when it can't follow it
func (rt *Runtime) runFeatureFloor(ctx context.Context) error {
	ticker := rt.clock.NewTicker(rt.featureFloorPollInterval)
	defer ticker.Stop()

	for {
		select {
		case err := <-rt.floorFatal:
			return err
		case <-ticker.C():
			floor, err := rt.raiseFeatureFloor(ctx)
			if err != nil {
				rt.log.WarnContext(ctx, "Failed to recompute the cluster feature floor", slog.Any("error", err))
				continue
			}
			rt.observeFeatureFloor(floor)
		case <-ctx.Done():
			return nil
		}
	}
}
