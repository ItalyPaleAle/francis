package featurelevel

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/featurelevels"
)

func TestReport(t *testing.T) {
	// Without limits a member reports the latest level it supports
	assert.Equal(t, featurelevels.Latest(), Report())

	// Each limit can only lower the level, and negative values count as the baseline level 0
	assert.Equal(t, featurelevels.TrustPQ(), Report(featurelevels.TrustPQ(), featurelevels.Latest()))
	assert.Equal(t, components.FeatureLevel(0), Report(0))
	assert.Equal(t, components.FeatureLevel(0), Report(-1))
	assert.Equal(t, featurelevels.Latest(), Report(featurelevels.Latest()+1))
}

func TestCheckReachable(t *testing.T) {
	err := CheckReachable(featurelevels.Latest(), featurelevels.Latest())
	require.NoError(t, err)

	// A floor from a newer release is above every level this release can reach
	err = CheckReachable(featurelevels.Latest()+1, featurelevels.Latest())
	require.ErrorIs(t, err, ErrAboveReachable)
	require.ErrorContains(t, err, "upgrade Francis")

	// A member held back below the latest level can't follow a floor above it
	err = CheckReachable(featurelevels.TrustPQ(), 0)
	require.ErrorIs(t, err, ErrAboveReachable)
}

func TestFloor(t *testing.T) {
	f := NewFloor()
	assert.Equal(t, components.FeatureLevel(0), f.Get())

	var raised []components.FeatureLevel
	f.Subscribe(func(l components.FeatureLevel) {
		raised = append(raised, l)
	})

	// The floor only rises, and subscribers see each raise once and in order
	assert.True(t, f.Observe(featurelevels.TrustPQ()))
	assert.False(t, f.Observe(featurelevels.TrustPQ()))
	assert.False(t, f.Observe(0))
	assert.False(t, f.Observe(-1))
	assert.True(t, f.Observe(featurelevels.PQ()))
	assert.Equal(t, []components.FeatureLevel{featurelevels.TrustPQ(), featurelevels.PQ()}, raised)

	// A level from a newer release is kept, so every feature this release knows stays on
	assert.True(t, f.Observe(featurelevels.Latest()+1))
	assert.Equal(t, featurelevels.Latest()+1, f.Get())
}
