package components

import (
	"fmt"
)

// FeatureLevel is a cluster feature level, which gates changes that every member of the cluster must support before any member can rely on them
// Each member reports the highest level it supports and can use right now, and the cluster records the lowest level among its live members as a floor that only rises
// A feature introduced at level N is enabled cluster-wide once the floor reaches N, and from then on a member below N can't join
// Levels are cumulative, so a member at level N supports every feature of the levels below N
type FeatureLevel int

const (
	// FeatureLevelUnknown is the zero value, which providers treat as FeatureLevelBaseline
	FeatureLevelUnknown FeatureLevel = 0
	// FeatureLevelBaseline is the level of releases without feature levels, which don't report one
	// Members that present and trust only Ed25519 credentials are at this level
	FeatureLevelBaseline FeatureLevel = 1
	// FeatureLevelTrustPQ trusts the ML-DSA-87 roots, while still presenting Ed25519 credentials
	// Once the floor reaches it, members start presenting ML-DSA-87 credentials
	FeatureLevelTrustPQ FeatureLevel = 2
	// FeatureLevelPQ presents ML-DSA-87 on every credential
	// Once the floor reaches it, members retire Ed25519 credentials
	FeatureLevelPQ FeatureLevel = 3
)

// LatestFeatureLevel is the highest feature level this release supports
const LatestFeatureLevel = FeatureLevelPQ

// Normalize maps the zero value, and any other value below FeatureLevelBaseline, to FeatureLevelBaseline
// It keeps levels above LatestFeatureLevel, which newer releases report, as they are
func (l FeatureLevel) Normalize() FeatureLevel {
	if l < FeatureLevelBaseline {
		return FeatureLevelBaseline
	}
	return l
}

// Valid reports whether the level is a real level rather than the zero value or a negative number
// Levels above LatestFeatureLevel are valid, since newer releases report them
func (l FeatureLevel) Valid() bool {
	return l >= FeatureLevelBaseline
}

// Supported reports whether this release knows the features of the level
func (l FeatureLevel) Supported() bool {
	return l.Valid() && l <= LatestFeatureLevel
}

// String implements fmt.Stringer
func (l FeatureLevel) String() string {
	switch {
	case l == FeatureLevelUnknown:
		return "unknown"
	case l == FeatureLevelBaseline:
		return "1 (baseline)"
	case l == FeatureLevelTrustPQ:
		return "2 (trusts ML-DSA-87)"
	case l == FeatureLevelPQ:
		return "3 (ML-DSA-87)"
	case l > LatestFeatureLevel:
		return fmt.Sprintf("%d (newer release)", int(l))
	default:
		return fmt.Sprintf("%d (invalid)", int(l))
	}
}
