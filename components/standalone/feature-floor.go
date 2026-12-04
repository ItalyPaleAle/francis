package standalone

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"

	"github.com/italypaleale/francis/components"
)

// featureFloorMetadataKey is the key of the metadata row that persists the cluster feature floor
const featureFloorMetadataKey = "feature-floor"

// parseFeatureFloor decodes a persisted feature floor, treating a missing or malformed value as level 1
func parseFeatureFloor(raw string) components.FeatureLevel {
	v, err := strconv.Atoi(raw)
	if err != nil {
		return components.FeatureLevelBaseline
	}
	return components.FeatureLevel(v).Normalize()
}

// SaveFeatureFloor implements internal.FeatureFloorStore
func (s *StandaloneSQLiteBacked) SaveFeatureFloor(ctx context.Context, floor components.FeatureLevel) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(queryCtx,
		`INSERT INTO `+s.tablePrefix+`metadata (key, value) VALUES (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`,
		featureFloorMetadataKey, strconv.Itoa(int(floor.Normalize())),
	)
	if err != nil {
		return fmt.Errorf("error saving the cluster feature floor: %w", err)
	}
	return nil
}

// loadFeatureFloor reads the persisted cluster feature floor into the provider
func (s *StandaloneSQLiteBacked) loadFeatureFloor(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var raw string
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := s.db.QueryRowContext(queryCtx,
		`SELECT value FROM `+s.tablePrefix+`metadata WHERE key = ?`,
		featureFloorMetadataKey,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	} else if err != nil {
		return fmt.Errorf("error loading the cluster feature floor: %w", err)
	}

	s.SetFeatureFloor(parseFeatureFloor(raw))
	return nil
}

// SaveFeatureFloor implements internal.FeatureFloorStore
func (s *StandalonePostgresBacked) SaveFeatureFloor(ctx context.Context, floor components.FeatureLevel) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.Exec(queryCtx,
		`INSERT INTO `+s.tablePrefix+`metadata (key, value) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
		featureFloorMetadataKey, strconv.Itoa(int(floor.Normalize())),
	)
	if err != nil {
		return fmt.Errorf("error saving the cluster feature floor: %w", err)
	}
	return nil
}

// loadFeatureFloor reads the persisted cluster feature floor into the provider
func (s *StandalonePostgresBacked) loadFeatureFloor(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var raw string
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := s.db.QueryRow(queryCtx,
		`SELECT value FROM `+s.tablePrefix+`metadata WHERE key = $1`,
		featureFloorMetadataKey,
	).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	} else if err != nil {
		return fmt.Errorf("error loading the cluster feature floor: %w", err)
	}

	s.SetFeatureFloor(parseFeatureFloor(raw))
	return nil
}
