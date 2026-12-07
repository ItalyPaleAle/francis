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

// featureFloorPollInterval is the default interval for recomputing the cluster feature floor
const featureFloorPollInterval = 10 * time.Second

// sessionErrorFeatureFloor is the WebTransport application error code sent when closing a session retired by a feature floor increase
const sessionErrorFeatureFloor = 3

// featureLevel returns the feature level this runtime reports with its membership
func (rt *Runtime) featureLevel() components.FeatureLevel {
	return featurelevel.Report(
		cryptopolicy.LevelLimit(rt.serverCertAlgorithm(), rt.forceLegacyCrypto),
	)
}

// checkFloorReachable returns an error if floor exceeds the highest level this runtime can support
func (rt *Runtime) checkFloorReachable(floor components.FeatureLevel) error {
	err := featurelevel.CheckReachable(floor, cryptopolicy.ReachableLevel(rt.forceLegacyCrypto))
	if err != nil && rt.forceLegacyCrypto {
		return errForceLegacyCrypto
	}
	return err
}

// observeFeatureFloor updates the observed cluster feature floor, or stops the runtime if the floor exceeds what this runtime supports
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

// onFeatureFloorRaised records the metric and logs when the cluster feature floor increases
func (rt *Runtime) onFeatureFloorRaised(floor components.FeatureLevel) {
	rt.metrics.recordFeatureFloor(floor)
	rt.log.Info("Cluster feature floor raised", slog.Int("floor", int(floor)))
}

// raiseFeatureFloor recomputes and returns the cluster feature floor from the provider
func (rt *Runtime) raiseFeatureFloor(ctx context.Context) (components.FeatureLevel, error) {
	rCtx, cancel := context.WithTimeout(ctx, rt.providerRequestTimeout)
	defer cancel()
	return rt.provider.RaiseFeatureFloor(rCtx)
}

// initFeatureFloor registers this replica's membership and synchronizes with the cluster feature floor before serving traffic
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

	// Unregister membership if this runtime cannot support the current floor so it does not hold the floor back
	err = rt.checkFloorReachable(floor)
	if err != nil {
		uCtx, uCancel := context.WithTimeout(context.WithoutCancel(ctx), rt.providerRequestTimeout)
		_ = rt.provider.UnregisterRuntime(uCtx, rt.runtimeID, address)
		uCancel()
		return err
	}
	rt.metrics.recordFeatureFloor(floor)

	// Apply the floor and re-register if this runtime's own feature level increased as a result (e.g. after switching its server cert to ML-DSA-87)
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

// runFeatureFloor periodically recomputes the cluster feature floor and stops the runtime if the floor exceeds what this runtime supports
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
