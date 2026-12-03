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

// cryptoFloorMetadataKey is the key of the metadata row that persists the cluster crypto floor
const cryptoFloorMetadataKey = "crypto-floor"

// parseCryptoFloor decodes a persisted crypto floor, treating a missing or malformed value as level 1
func parseCryptoFloor(raw string) components.CryptoLevel {
	v, err := strconv.Atoi(raw)
	if err != nil {
		return components.CryptoLevelLegacy
	}
	return components.CryptoLevel(v).Normalize()
}

// SaveCryptoFloor implements internal.CryptoFloorStore
func (s *StandaloneSQLiteBacked) SaveCryptoFloor(ctx context.Context, floor components.CryptoLevel) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(queryCtx,
		`INSERT INTO `+s.tablePrefix+`metadata (key, value) VALUES (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`,
		cryptoFloorMetadataKey, strconv.Itoa(int(floor.Normalize())),
	)
	if err != nil {
		return fmt.Errorf("error saving the cluster crypto floor: %w", err)
	}
	return nil
}

// loadCryptoFloor reads the persisted cluster crypto floor into the provider
func (s *StandaloneSQLiteBacked) loadCryptoFloor(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var raw string
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := s.db.QueryRowContext(queryCtx,
		`SELECT value FROM `+s.tablePrefix+`metadata WHERE key = ?`,
		cryptoFloorMetadataKey,
	).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	} else if err != nil {
		return fmt.Errorf("error loading the cluster crypto floor: %w", err)
	}

	s.SetCryptoFloor(parseCryptoFloor(raw))
	return nil
}

// SaveCryptoFloor implements internal.CryptoFloorStore
func (s *StandalonePostgresBacked) SaveCryptoFloor(ctx context.Context, floor components.CryptoLevel) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.Exec(queryCtx,
		`INSERT INTO `+s.tablePrefix+`metadata (key, value) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
		cryptoFloorMetadataKey, strconv.Itoa(int(floor.Normalize())),
	)
	if err != nil {
		return fmt.Errorf("error saving the cluster crypto floor: %w", err)
	}
	return nil
}

// loadCryptoFloor reads the persisted cluster crypto floor into the provider
func (s *StandalonePostgresBacked) loadCryptoFloor(ctx context.Context) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var raw string
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := s.db.QueryRow(queryCtx,
		`SELECT value FROM `+s.tablePrefix+`metadata WHERE key = $1`,
		cryptoFloorMetadataKey,
	).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	} else if err != nil {
		return fmt.Errorf("error loading the cluster crypto floor: %w", err)
	}

	s.SetCryptoFloor(parseCryptoFloor(raw))
	return nil
}
