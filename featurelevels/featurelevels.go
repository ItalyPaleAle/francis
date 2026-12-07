// Package featurelevels defines the cluster feature levels that gate features requiring support from every member of the cluster
// Level 0 is the baseline that every member supports, including members from releases that predate feature levels
// To add a feature level, add a function returning the next level and update Latest
package featurelevels

import (
	"github.com/italypaleale/francis/components"
)

// TrustPQ returns the feature level at which members trust ML-DSA-87 roots while still presenting Ed25519 credentials
func TrustPQ() components.FeatureLevel {
	return 1
}

// PQ returns the feature level at which members present ML-DSA-87 credentials and Ed25519 is retired
func PQ() components.FeatureLevel {
	return 2
}

// Latest returns the highest feature level supported by this release
func Latest() components.FeatureLevel {
	return PQ()
}
