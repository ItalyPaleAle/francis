package featurelevel

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
)

func TestReport(t *testing.T) {
	// Without limits a member reports the latest level it supports
	assert.Equal(t, components.LatestFeatureLevel, Report())

	// Each limit can only lower the level, and the zero value counts as level 1
	assert.Equal(t, components.FeatureLevelTrustPQ, Report(components.FeatureLevelTrustPQ, components.LatestFeatureLevel))
	assert.Equal(t, components.FeatureLevelBaseline, Report(components.FeatureLevelUnknown))
	assert.Equal(t, components.LatestFeatureLevel, Report(components.LatestFeatureLevel+1))
}

func TestCheckReachable(t *testing.T) {
	err := CheckReachable(components.LatestFeatureLevel, components.LatestFeatureLevel)
	require.NoError(t, err)

	// A floor from a newer release is above every level this release can reach
	err = CheckReachable(components.LatestFeatureLevel+1, components.LatestFeatureLevel)
	require.ErrorIs(t, err, ErrAboveReachable)
	require.ErrorContains(t, err, "upgrade Francis")

	// A member held back below the latest level can't follow a floor above it
	err = CheckReachable(components.FeatureLevelTrustPQ, components.FeatureLevelBaseline)
	require.ErrorIs(t, err, ErrAboveReachable)
}

func TestFloor(t *testing.T) {
	f := NewFloor()
	assert.Equal(t, components.FeatureLevelBaseline, f.Get())

	var raised []components.FeatureLevel
	f.Subscribe(func(l components.FeatureLevel) {
		raised = append(raised, l)
	})

	// The floor only rises, and subscribers see each raise once and in order
	assert.True(t, f.Observe(components.FeatureLevelTrustPQ))
	assert.False(t, f.Observe(components.FeatureLevelTrustPQ))
	assert.False(t, f.Observe(components.FeatureLevelBaseline))
	assert.False(t, f.Observe(components.FeatureLevelUnknown))
	assert.True(t, f.Observe(components.FeatureLevelPQ))
	assert.Equal(t, []components.FeatureLevel{components.FeatureLevelTrustPQ, components.FeatureLevelPQ}, raised)

	// A level from a newer release is kept, so every feature this release knows stays on
	assert.True(t, f.Observe(components.LatestFeatureLevel+1))
	assert.Equal(t, components.LatestFeatureLevel+1, f.Get())
}
