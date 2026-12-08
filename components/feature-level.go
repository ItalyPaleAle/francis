package components

// FeatureLevel represents a cluster feature level used to coordinate rollouts across all runtimes and hosts
// Each member reports the highest level it currently supports, and the cluster tracks the minimum across live members as a floor that only increases
// Once the floor reaches level N, features for that level are enabled cluster-wide and members below level N cannot join
// Level 0 is the baseline, which is also the level of members from releases that predate feature levels
// The levels that gate each feature are defined in the featurelevels package
type FeatureLevel int

// Normalize maps negative values to the baseline level 0 while preserving higher levels from newer releases
func (l FeatureLevel) Normalize() FeatureLevel {
	return max(l, 0)
}
