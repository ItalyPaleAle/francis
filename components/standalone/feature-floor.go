package standalone

import (
	"context"
	"fmt"
	"strconv"

	"github.com/italypaleale/francis/components"
)

// featureFloorMetadataKey is the key of the metadata row that persists the cluster feature floor
const featureFloorMetadataKey = "feature-floor"

// featureFloorLegacyMetadataKey is the metadata key recording whether the cluster has had a level 0 member ("1" or "0")
const featureFloorLegacyMetadataKey = "feature-floor-legacy"

// parseFeatureFloor decodes a persisted feature floor, treating a missing or malformed value as the baseline level 0
func parseFeatureFloor(raw string) components.FeatureLevel {
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0
	}
	return components.FeatureLevel(v).Normalize()
}

// formatFeatureFloorLegacy encodes whether the cluster has had a member at level 0
func formatFeatureFloorLegacy(legacy bool) string {
	if legacy {
		return "1"
	}
	return "0"
}

// SaveFeatureFloor implements internal.FeatureFloorStore
func (s *StandaloneSQLiteBacked) SaveFeatureFloor(ctx context.Context, floor components.FeatureLevel, legacy bool) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(queryCtx,
		`INSERT INTO `+s.tablePrefix+`metadata (key, value) VALUES (?, ?), (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`,
		featureFloorMetadataKey, strconv.Itoa(int(floor.Normalize())),
		featureFloorLegacyMetadataKey, formatFeatureFloorLegacy(legacy),
	)
	if err != nil {
		return fmt.Errorf("error saving the cluster feature floor: %w", err)
	}
	return nil
}

// loadFeatureFloor reads the persisted cluster feature floor and legacy flag into the provider
func (s *StandaloneSQLiteBacked) loadFeatureFloor(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := s.db.QueryContext(queryCtx,
		`SELECT key, value FROM `+s.tablePrefix+`metadata WHERE key IN (?, ?)`,
		featureFloorMetadataKey, featureFloorLegacyMetadataKey,
	)
	if err != nil {
		return fmt.Errorf("error loading the cluster feature floor: %w", err)
	}
	defer rows.Close()

	values := make(map[string]string, 2)
	for rows.Next() {
		var key, value string
		err = rows.Scan(&key, &value)
		if err != nil {
			return fmt.Errorf("error loading the cluster feature floor: %w", err)
		}
		values[key] = value
	}
	err = rows.Err()
	if err != nil {
		return fmt.Errorf("error loading the cluster feature floor: %w", err)
	}

	s.SetFeatureFloor(parseFeatureFloor(values[featureFloorMetadataKey]), values[featureFloorLegacyMetadataKey] == "1")
	return nil
}

// SaveFeatureFloor implements internal.FeatureFloorStore
func (s *StandalonePostgresBacked) SaveFeatureFloor(ctx context.Context, floor components.FeatureLevel, legacy bool) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.Exec(queryCtx,
		`INSERT INTO `+s.tablePrefix+`metadata (key, value) VALUES ($1, $2), ($3, $4)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
		featureFloorMetadataKey, strconv.Itoa(int(floor.Normalize())),
		featureFloorLegacyMetadataKey, formatFeatureFloorLegacy(legacy),
	)
	if err != nil {
		return fmt.Errorf("error saving the cluster feature floor: %w", err)
	}
	return nil
}

// loadFeatureFloor reads the persisted cluster feature floor and legacy flag into the provider
func (s *StandalonePostgresBacked) loadFeatureFloor(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := s.db.Query(queryCtx,
		`SELECT key, value FROM `+s.tablePrefix+`metadata WHERE key IN ($1, $2)`,
		featureFloorMetadataKey, featureFloorLegacyMetadataKey,
	)
	if err != nil {
		return fmt.Errorf("error loading the cluster feature floor: %w", err)
	}
	defer rows.Close()

	values := make(map[string]string, 2)
	for rows.Next() {
		var key, value string
		err = rows.Scan(&key, &value)
		if err != nil {
			return fmt.Errorf("error loading the cluster feature floor: %w", err)
		}
		values[key] = value
	}
	err = rows.Err()
	if err != nil {
		return fmt.Errorf("error loading the cluster feature floor: %w", err)
	}

	s.SetFeatureFloor(parseFeatureFloor(values[featureFloorMetadataKey]), values[featureFloorLegacyMetadataKey] == "1")
	return nil
}
