package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	sqltransactions "github.com/italypaleale/go-sql-utils/transactions/sql"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/clusterstate"
	"github.com/italypaleale/francis/internal/featurelevel"
)

// readClusterState reads the singleton cluster_config row using the given transaction
// SQLite opens write transactions with txlock=immediate, so the transaction already holds the database write lock and the value is read atomically with the rest of the registration
func (s *SQLiteProvider) readClusterState(ctx context.Context, tx querier) (clusterstate.State, error) {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var (
		maxHosts sql.NullInt64
		owner    sql.NullString
		expires  sql.NullInt64
	)
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := tx.QueryRowContext(queryCtx,
		`SELECT max_hosts, exclusive_owner, exclusive_expires_at FROM `+s.tablePrefix+`cluster_config WHERE cluster_config_id = 1`,
	).Scan(&maxHosts, &owner, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		// The row is seeded by a migration, so it should always exist
		// Treat a missing row as an empty (unclaimed, unlocked) state
		return clusterstate.State{}, nil
	} else if err != nil {
		return clusterstate.State{}, fmt.Errorf("error reading cluster state: %w", err)
	}

	state := clusterstate.State{
		ExclusiveOwner:     owner.String,
		ExclusiveExpiresAt: expires.Int64,
	}
	if maxHosts.Valid {
		v := int(maxHosts.Int64)
		state.MaxHosts = &v
	}
	return state, nil
}

// checkClusterNotLocked returns ErrClusterLocked if an exclusive-access lease is live at nowMs
// It must run inside a write transaction, which holds the database write lock (txlock=immediate), so AcquireExclusiveLease can't take the lease until the transaction ends
func (s *SQLiteProvider) checkClusterNotLocked(ctx context.Context, tx querier, nowMs int64) error {
	state, err := s.readClusterState(ctx, tx)
	if err != nil {
		return err
	}
	if state.LeaseLive(nowMs) {
		return components.ErrClusterLocked
	}
	return nil
}

// setClusterMaxHosts records the effective cluster host limit in the cluster_config row using the given transaction
// This is called when a host claims the limit for a cluster that is empty or has not had one set yet
func (s *SQLiteProvider) setClusterMaxHosts(ctx context.Context, tx *sql.Tx, maxHosts int) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := tx.ExecContext(queryCtx,
		`UPDATE `+s.tablePrefix+`cluster_config SET max_hosts = ? WHERE cluster_config_id = 1`,
		maxHosts,
	)
	if err != nil {
		return fmt.Errorf("error setting cluster max hosts: %w", err)
	}
	return nil
}

// enforceClusterAdmission checks the exclusive-access lease and the host limit before a new host is inserted
// It runs inside the registration transaction, which holds the database write lock for its whole duration (txlock=immediate), so the cluster_config row, host count, and insert are all serialized together
func (s *SQLiteProvider) enforceClusterAdmission(ctx context.Context, tx *sql.Tx, nowMs int64) error {
	state, err := s.readClusterState(ctx, tx)
	if err != nil {
		return err
	}

	// Reject registration while an exclusive-access lease is held
	if state.LeaseLive(nowMs) {
		return components.ErrClusterLocked
	}

	// Count the hosts that are currently healthy
	// After the stale-host prune earlier in this transaction these are all the rows, but the predicate keeps it correct regardless
	cutoff := nowMs - s.cfg.HostHealthCheckDeadline.Milliseconds()
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var healthy int
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err = tx.QueryRowContext(queryCtx,
		`SELECT count(*) FROM `+s.tablePrefix+`hosts WHERE host_last_health_check >= ?`,
		cutoff,
	).Scan(&healthy)
	if err != nil {
		return fmt.Errorf("error counting hosts: %w", err)
	}

	// Reconcile the configured limit with the cluster's effective limit
	// An unset limit, or an empty cluster, lets this host claim (or re-claim) the limit, which is what allows changing it after a full cluster shutdown
	// Otherwise the values must match
	switch {
	case state.MaxHosts == nil || healthy == 0:
		err = s.setClusterMaxHosts(ctx, tx, s.cfg.MaxHosts)
		if err != nil {
			return err
		}
	case *state.MaxHosts != s.cfg.MaxHosts:
		return components.ErrMaxHostsMismatch
	}

	// Enforce the limit, where 0 means unlimited
	if s.cfg.MaxHosts > 0 && healthy >= s.cfg.MaxHosts {
		return components.ErrClusterFull
	}

	return nil
}

// AcquireExclusiveLease acquires or re-acquires the cluster exclusive-access lease for owner, extending it to now+ttl
// It returns ErrExclusiveHeld if a different owner currently holds a live (non-expired) lease
func (s *SQLiteProvider) AcquireExclusiveLease(ctx context.Context, owner string, ttl time.Duration) (time.Time, error) {
	now := s.clock.Now()
	expiresAt := now.Add(ttl)

	// A single conditional update is race-free: SQLite serializes writers, so at most one caller can set the lease when it is free
	// The lease may be taken when it is absent, expired, or already owned by this same owner (a re-acquire)
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	res, err := s.db.ExecContext(queryCtx,
		`UPDATE `+s.tablePrefix+`cluster_config
		SET exclusive_owner = ?, exclusive_expires_at = ?
		WHERE cluster_config_id = 1
			AND (
				exclusive_expires_at IS NULL
				OR exclusive_expires_at < ?
				OR exclusive_owner = ?
			)`,
		owner, expiresAt.UnixMilli(), now.UnixMilli(), owner,
	)
	if err != nil {
		return time.Time{}, fmt.Errorf("error acquiring exclusive lease: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return time.Time{}, fmt.Errorf("error counting affected rows: %w", err)
	}
	if affected == 0 {
		return time.Time{}, components.ErrExclusiveHeld
	}

	return expiresAt, nil
}

// RenewExclusiveLease extends the exclusive-access lease for owner to now+ttl
// It returns ErrExclusiveHeld if owner no longer holds a live lease, so the caller can treat the lease as lost
func (s *SQLiteProvider) RenewExclusiveLease(ctx context.Context, owner string, ttl time.Duration) (time.Time, error) {
	now := s.clock.Now()
	expiresAt := now.Add(ttl)

	// Only renew when this owner still holds a live lease
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	res, err := s.db.ExecContext(queryCtx,
		`UPDATE `+s.tablePrefix+`cluster_config
		SET exclusive_expires_at = ?
		WHERE cluster_config_id = 1
			AND exclusive_owner = ?
			AND exclusive_expires_at >= ?`,
		expiresAt.UnixMilli(), owner, now.UnixMilli(),
	)
	if err != nil {
		return time.Time{}, fmt.Errorf("error renewing exclusive lease: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return time.Time{}, fmt.Errorf("error counting affected rows: %w", err)
	}
	if affected == 0 {
		return time.Time{}, components.ErrExclusiveHeld
	}

	return expiresAt, nil
}

// GetExclusiveLease returns the holder and expiry of the cluster exclusive-access lease, or a zero value when no live lease is held
func (s *SQLiteProvider) GetExclusiveLease(ctx context.Context) (components.ExclusiveLeaseInfo, error) {
	nowMs := s.clock.Now().UnixMilli()

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var (
		owner   sql.NullString
		expires sql.NullInt64
	)
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := s.db.QueryRowContext(queryCtx,
		`SELECT exclusive_owner, exclusive_expires_at FROM `+s.tablePrefix+`cluster_config WHERE cluster_config_id = 1`,
	).Scan(&owner, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		// The row is seeded by a migration, so a missing row means no lease
		return components.ExclusiveLeaseInfo{}, nil
	} else if err != nil {
		return components.ExclusiveLeaseInfo{}, fmt.Errorf("error reading exclusive lease: %w", err)
	}

	// A lease is live with the same rule AcquireExclusiveLease applies
	if owner.String == "" || !expires.Valid || expires.Int64 < nowMs {
		return components.ExclusiveLeaseInfo{}, nil
	}

	return components.ExclusiveLeaseInfo{
		Owner:     owner.String,
		ExpiresAt: time.UnixMilli(expires.Int64),
	}, nil
}

// ReleaseExclusiveLease clears the exclusive-access lease if it is held by owner
// It is idempotent: releasing a lease this owner does not hold is not an error
func (s *SQLiteProvider) ReleaseExclusiveLease(ctx context.Context, owner string) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := s.db.ExecContext(queryCtx,
		`UPDATE `+s.tablePrefix+`cluster_config
		SET exclusive_owner = NULL, exclusive_expires_at = NULL
		WHERE cluster_config_id = 1
			AND exclusive_owner = ?`,
		owner,
	)
	if err != nil {
		return fmt.Errorf("error releasing exclusive lease: %w", err)
	}
	return nil
}

// featureLevelBelowFloorMessage is the error message raised by the feature level triggers
const featureLevelBelowFloorMessage = "FEATURE_LEVEL_BELOW_FLOOR"

// mapFeatureLevelError maps a FEATURE_LEVEL_BELOW_FLOOR trigger abort to components.ErrFeatureLevelBelowFloor
func mapFeatureLevelError(err error) error {
	if err == nil || !strings.Contains(err.Error(), featureLevelBelowFloorMessage) {
		return err
	}
	return components.ErrFeatureLevelBelowFloor
}

// readFeatureFloorState reads the stored cluster feature floor state and whether a recomputation is pending, defaulting to the baseline level 0 if no row exists
func (s *SQLiteProvider) readFeatureFloorState(ctx context.Context, db querier) (featurelevel.FloorState, bool, error) {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var (
		floor        int
		dirty        int
		legacy       int
		pending      int
		pendingSince int64
	)
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := db.
		QueryRowContext(queryCtx,
			`SELECT
				feature_floor, feature_floor_dirty, feature_floor_legacy, feature_floor_pending, feature_floor_pending_since
			FROM `+s.tablePrefix+`cluster_config
			WHERE cluster_config_id = 1`,
		).
		Scan(&floor, &dirty, &legacy, &pending, &pendingSince)
	if errors.Is(err, sql.ErrNoRows) {
		return featurelevel.FloorState{}, false, nil
	} else if err != nil {
		return featurelevel.FloorState{}, false, fmt.Errorf("error reading the cluster feature floor: %w", err)
	}

	st := featurelevel.FloorState{
		Floor:   components.FeatureLevel(floor),
		Legacy:  legacy != 0,
		Pending: components.FeatureLevel(pending),
	}
	if pendingSince > 0 {
		st.PendingSince = time.UnixMilli(pendingSince)
	}
	return st, dirty != 0, nil
}

// readFeatureFloor reads the cluster feature floor and whether a recomputation is due
func (s *SQLiteProvider) readFeatureFloor(ctx context.Context, db querier) (components.FeatureLevel, bool, error) {
	st, dirty, err := s.readFeatureFloorState(ctx, db)
	if err != nil {
		return 0, false, err
	}
	return st.Floor, dirty || st.Due(s.clock.Now(), s.cfg.FeatureFloorSettle()), nil
}

// featureFloorDueExpr returns a scalar subquery that is non-zero when the floor is dirty or a pending raise started at or before the placeholder timestamp
func (s *SQLiteProvider) featureFloorDueExpr() string {
	return `coalesce((SELECT feature_floor_dirty OR (feature_floor_pending > feature_floor AND feature_floor_pending_since <= ?) FROM ` + s.tablePrefix + `cluster_config WHERE cluster_config_id = 1), 0)`
}

// featureFloorDueCutoff returns the argument for the placeholder of featureFloorDueExpr
func (s *SQLiteProvider) featureFloorDueCutoff(nowMs int64) int64 {
	return nowMs - s.cfg.FeatureFloorSettle().Milliseconds()
}

// markFeatureFloorDirty persists that a floor recomputation is pending so another process or health check retries it if this one exits
func (s *SQLiteProvider) markFeatureFloorDirty(ctx context.Context) {
	queryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
	defer cancel()

	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, _ = s.db.ExecContext(queryCtx,
		`UPDATE `+s.tablePrefix+`cluster_config SET feature_floor_dirty = 1 WHERE cluster_config_id = 1`,
	)
}

// minLiveFeatureLevel returns the minimum feature level across live hosts and runtimes, or false if none are live
func (s *SQLiteProvider) minLiveFeatureLevel(ctx context.Context, db querier, nowMs int64) (components.FeatureLevel, bool, error) {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var minLevel sql.NullInt64
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := db.QueryRowContext(queryCtx,
		`SELECT min(lvl) FROM (
			SELECT coalesce(host_feature_level, 0) AS lvl
			FROM `+s.tablePrefix+`hosts
			WHERE host_last_health_check >= ?
			UNION ALL
			SELECT coalesce(runtime_feature_level, 0) AS lvl
			FROM `+s.tablePrefix+`runtimes
			WHERE runtime_expires_at >= ?
		)`,
		nowMs-s.cfg.HostHealthCheckDeadline.Milliseconds(),
		nowMs,
	).Scan(&minLevel)
	if err != nil {
		return 0, false, fmt.Errorf("error reading the lowest feature level: %w", err)
	}
	if !minLevel.Valid {
		return 0, false, nil
	}

	return components.FeatureLevel(minLevel.Int64), true, nil
}

// raiseFeatureFloorTx recomputes and updates the cluster feature floor inside an immediate write transaction
// Crashed members whose leases expire without unregistering keep holding the stored floor until another member joins, leaves, or changes its level
func (s *SQLiteProvider) raiseFeatureFloorTx(ctx context.Context, tx querier, nowMs int64) (components.FeatureLevel, error) {
	st, dirty, err := s.readFeatureFloorState(ctx, tx)
	if err != nil {
		return 0, err
	}

	minLevel, ok, err := s.minLiveFeatureLevel(ctx, tx, nowMs)
	if err != nil {
		return 0, err
	}

	// Skip the write if the state is unchanged and not dirty
	next := st.Next(minLevel, ok, time.UnixMilli(nowMs), s.cfg.FeatureFloorSettle())
	if !dirty && next.Equal(st) {
		return st.Floor, nil
	}

	var pendingSince int64
	if next.Pending > 0 {
		pendingSince = next.PendingSince.UnixMilli()
	}

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err = tx.ExecContext(queryCtx,
		`UPDATE `+s.tablePrefix+`cluster_config
		SET
			feature_floor = ?,
			feature_floor_dirty = 0,
			feature_floor_pending = ?,
			feature_floor_pending_since = ?
		WHERE cluster_config_id = 1`,
		int(next.Floor), int(next.Pending), pendingSince,
	)
	if err != nil {
		return 0, fmt.Errorf("error updating the cluster feature floor: %w", err)
	}

	return next.Floor, nil
}

// checkFeatureLevel recomputes the cluster feature floor inside a registration transaction and rejects the registration if level is below the floor
func (s *SQLiteProvider) checkFeatureLevel(ctx context.Context, tx querier, level components.FeatureLevel, nowMs int64) (components.FeatureLevel, error) {
	floor, err := s.raiseFeatureFloorTx(ctx, tx, nowMs)
	if err != nil {
		return 0, err
	}

	level = level.Normalize()
	if level < floor {
		return 0, fmt.Errorf("%w: feature level %d is below the cluster feature floor %d", components.ErrFeatureLevelBelowFloor, level, floor)
	}

	return floor, nil
}

// GetFeatureFloor implements components.ManagementProvider
func (s *SQLiteProvider) GetFeatureFloor(ctx context.Context) (components.FeatureLevel, error) {
	floor, _, err := s.readFeatureFloor(ctx, s.db)
	return floor, err
}

// RaiseFeatureFloor recomputes and returns the cluster feature floor
func (s *SQLiteProvider) RaiseFeatureFloor(ctx context.Context) (components.FeatureLevel, error) {
	nowMs := s.clock.Now().UnixMilli()

	// Fast path without acquiring the write lock when not dirty and the state would not change
	st, dirty, err := s.readFeatureFloorState(ctx, s.db)
	if err != nil {
		s.floorDirty.Store(true)
		return 0, err
	}
	if !dirty && !s.floorDirty.Load() {
		minLevel, ok, err := s.minLiveFeatureLevel(ctx, s.db, nowMs)
		if err != nil {
			s.floorDirty.Store(true)
			return 0, err
		}

		if st.Next(minLevel, ok, time.UnixMilli(nowMs), s.cfg.FeatureFloorSettle()).Equal(st) {
			return st.Floor, nil
		}
	}

	floor, err := sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (components.FeatureLevel, error) {
		return s.raiseFeatureFloorTx(ctx, tx, s.clock.Now().UnixMilli())
	})
	if err != nil {
		s.floorDirty.Store(true)
		s.markFeatureFloorDirty(ctx)
		return 0, err
	}

	s.floorDirty.Store(false)
	return floor, nil
}
