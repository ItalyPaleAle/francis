package components

import (
	"errors"
	"time"
)

// ProviderConfig contains the configuration for the actor provider
type ProviderConfig struct {
	// Maximum interval between pings received from an actor host.
	HostHealthCheckDeadline time.Duration

	// Alarms lease duration
	AlarmsLeaseDuration time.Duration

	// Pre-fetch interval for alarms
	AlarmsFetchAheadInterval time.Duration

	// Batch size for pre-fetching alarms
	AlarmsFetchAheadBatchSize int

	// How long all live members must remain at or above a new feature level before the floor advances in clusters that have had a level 0 member
	// Gives members disconnected past the health check deadline, such as during a single-replica runtime restart, time to reconnect before the floor advances past them
	// Defaults to DefaultFeatureFloorSettleTime when 0
	FeatureFloorSettleTime time.Duration

	// Maximum number of hosts allowed to join the cluster at the same time
	// A value of 0 (the default) means there is no limit
	// The first host to join a cluster establishes the effective value, and a host configured with a different value is rejected (to change the limit, shut down the whole cluster first)
	MaxHosts int
}

// HealthCheckPolicy returns a fresh stateful policy derived from this configuration's deadline
func (o *ProviderConfig) HealthCheckPolicy() *HealthCheckPolicy {
	return NewHealthCheckPolicy(o.HostHealthCheckDeadline)
}

// FeatureFloorSettle returns FeatureFloorSettleTime, or DefaultFeatureFloorSettleTime if unset
func (o *ProviderConfig) FeatureFloorSettle() time.Duration {
	if o.FeatureFloorSettleTime <= 0 {
		return DefaultFeatureFloorSettleTime
	}
	return o.FeatureFloorSettleTime
}

// NewProviderConfig returns a ProviderConfig with all default values
func NewProviderConfig() ProviderConfig {
	return ProviderConfig{
		HostHealthCheckDeadline:   DefaultHostHealthCheckDeadline,
		AlarmsLeaseDuration:       DefaultAlarmsLeaseDuration,
		AlarmsFetchAheadInterval:  DefaultAlarmsFetchAheadInterval,
		AlarmsFetchAheadBatchSize: DefaultAlarmsFetchAheadBatchSize,
		FeatureFloorSettleTime:    DefaultFeatureFloorSettleTime,
	}
}

func (o *ProviderConfig) Validate() error {
	if o.HostHealthCheckDeadline <= time.Second {
		return errors.New("property HostHealthCheckDeadline is not valid: must be greater than 1s")
	}

	if o.AlarmsLeaseDuration < time.Second {
		return errors.New("property AlarmsLeaseDuration is not valid: must be at least 1s")
	}
	if o.AlarmsFetchAheadInterval < 100*time.Millisecond {
		return errors.New("property AlarmsFetchAheadInterval is not valid: must be at least 100ms")
	}
	if o.AlarmsFetchAheadBatchSize <= 0 {
		return errors.New("property AlarmsFetchAheadBatchSize is not valid: must be greater than 0")
	}
	if o.FeatureFloorSettleTime < 0 {
		return errors.New("property FeatureFloorSettleTime is not valid: must be greater than or equal to 0")
	}
	if o.MaxHosts < 0 {
		return errors.New("property MaxHosts is not valid: must be greater than or equal to 0")
	}

	return nil
}
