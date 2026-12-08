package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
	"uuid"

	sqltransactions "github.com/italypaleale/go-sql-utils/transactions/sql"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/ref"
	"github.com/italypaleale/francis/internal/utils"
)

func (s *SQLiteProvider) RegisterHost(ctx context.Context, req components.RegisterHostReq) (components.RegisterHostRes, error) {
	// If the host wants to reattach to an existing registration, take the dedicated path
	if req.ExistingHostID != "" {
		return s.reattachHost(ctx, req)
	}

	hostID := uuid.NewV7().String()

	var floor components.FeatureLevel
	_, oErr := sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (zero struct{}, err error) {
		now := s.clock.Now().UnixMilli()

		// Clear expired alarm leases before deleting failed hosts so the AFTER DELETE trigger on active_actors only preserves live lease IDs
		err = s.clearExpiredAlarmLeases(ctx, tx, now)
		if err != nil {
			return zero, err
		}

		// To start, we need to delete any actor host with the same address that has not sent a health check in the maximum allotted time
		// We need to do this because the hosts table has a unique index on the address, so two apps can't have the same address
		// If it's the same app that's restarted after a crash, then it will be able to re-register once the health checks have timed out
		// Because of the foreign key references, deleting a host also causes all actors hosted there to be deleted
		queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = tx.ExecContext(queryCtx,
			`DELETE FROM `+s.tablePrefix+`hosts
			WHERE host_last_health_check < ?`,
			now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
		)
		if err != nil {
			return zero, fmt.Errorf("error removing failed hosts: %w", err)
		}

		// Enforce cluster admission (exclusive-access lease, host limit, and limit agreement)
		// The transaction holds the database write lock for its whole duration (txlock=immediate), so the cluster row is read atomically with the count and insert below
		err = s.enforceClusterAdmission(ctx, tx, now)
		if err != nil {
			return zero, err
		}

		// Let's try to insert the host now
		// We don't do an upsert here on purpose, so if there's already an active host at the same address, this will cause a conflict
		queryCtx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = tx.ExecContext(queryCtx,
			`INSERT INTO `+s.tablePrefix+`hosts (host_id, host_address, host_last_health_check, host_session_id, host_runtime_id, host_feature_level)
			VALUES (?, ?, ?, ?, ?, ?)`,
			hostID,
			req.Address,
			now,
			utils.NullString(req.SessionID),
			utils.NullString(req.RuntimeID),
			int(req.FeatureLevel.Normalize()),
		)
		if isConstraintError(err) {
			return zero, components.ErrHostAlreadyRegistered
		} else if err != nil {
			return zero, fmt.Errorf("error inserting host: %w", err)
		}

		// Check the host's feature level against the cluster floor
		floor, err = s.checkFeatureLevel(ctx, tx, req.FeatureLevel, now)
		if err != nil {
			return zero, err
		}

		// Consume the join token inside the same transaction so a failed host insertion rolls back the token consumption atomically
		if req.JoinToken != "" {
			err = s.consumeJoinToken(ctx, tx, req.JoinToken, req.JoinTokenExpiresAt)
			if err != nil {
				return zero, err
			}
		}

		// Insert all supported host types
		err = s.insertHostActorTypes(ctx, tx, hostID, req.ActorTypes, false)
		if err != nil {
			return zero, fmt.Errorf("error inserting supported actor types: %w", err)
		}

		return zero, nil
	})
	if oErr != nil {
		return components.RegisterHostRes{}, fmt.Errorf("failed to register host: %w", oErr)
	}
	s.floorDirty.Store(false)

	return components.RegisterHostRes{
		HostID:       hostID,
		FeatureFloor: floor,
	}, nil
}

// reattachHost reattaches a reconnecting host to its existing registration, identified by req.ExistingHostID
// It refreshes the registration in place only while its health record is still live, so a host that reconnects quickly (e.g. after a runtime failover) keeps its identity and its actors
// A registration whose health record has expired is not reclaimable: the cluster has already written that host off and may have placed its actors elsewhere, so it is cleaned up like any other dead host and the caller is given a brand-new registration, whose Reattached of false tells it to drop everything it was still holding
// A brand-new registration is also created when the previous one no longer exists at all
func (s *SQLiteProvider) reattachHost(ctx context.Context, req components.RegisterHostReq) (components.RegisterHostRes, error) {
	// Generate a fresh ID up front, used only if we have to fall back to a new registration
	newHostID := uuid.NewV7().String()

	var (
		hostID     string
		reattached bool
		floor      components.FeatureLevel
	)
	_, oErr := sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (zero struct{}, err error) {
		now := s.clock.Now().UnixMilli()
		cutoff := now - s.cfg.HostHealthCheckDeadline.Milliseconds()

		// Clear expired alarm leases before deleting failed hosts so the AFTER DELETE trigger on active_actors only preserves live lease IDs
		err = s.clearExpiredAlarmLeases(ctx, tx, now)
		if err != nil {
			return zero, err
		}

		// Clean up unhealthy hosts
		queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = tx.ExecContext(queryCtx,
			`DELETE FROM `+s.tablePrefix+`hosts
			WHERE host_last_health_check < ?`,
			cutoff,
		)
		if err != nil {
			return zero, fmt.Errorf("error removing failed hosts: %w", err)
		}

		// Reject a reattach while an exclusive-access lease is held, so a locked cluster stays empty
		// A reattach never adds a host beyond the limit, so the host count and limit agreement are not re-checked here
		err = s.checkClusterNotLocked(ctx, tx, now)
		if err != nil {
			return zero, err
		}

		// Try to refresh the existing registration in place, handing it to the new session
		// A unique constraint violation here means a different, healthy host already holds the address
		queryCtx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
		var res sql.Result
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		res, err = tx.ExecContext(queryCtx,
			`UPDATE `+s.tablePrefix+`hosts
			SET host_address = ?, host_last_health_check = ?, host_session_id = ?, host_runtime_id = ?, host_draining = 0, host_drain_token = '', host_feature_level = ?
			WHERE host_id = ?`,
			req.Address, now, utils.NullString(req.SessionID), utils.NullString(req.RuntimeID), int(req.FeatureLevel.Normalize()), req.ExistingHostID,
		)
		if isConstraintError(err) {
			return zero, components.ErrHostAlreadyRegistered
		} else if err != nil {
			return zero, fmt.Errorf("error updating host: %w", err)
		}
		var affected int64
		affected, err = res.RowsAffected()
		if err != nil {
			return zero, fmt.Errorf("error counting affected rows: %w", err)
		}

		var activeHostID string
		if affected == 1 {
			activeHostID = req.ExistingHostID
			reattached = true
		} else {
			// Falling back to a brand-new registration adds a host, so enforce full cluster admission (exclusive lease, MaxHosts, and limit agreement)
			err = s.enforceClusterAdmission(ctx, tx, now)
			if err != nil {
				return zero, err
			}

			queryCtx, cancel = context.WithTimeout(ctx, s.timeout)
			defer cancel()
			// #nosec G202 -- the only concatenated value is the static table prefix, not user input
			_, err = tx.ExecContext(queryCtx,
				`INSERT INTO `+s.tablePrefix+`hosts (host_id, host_address, host_last_health_check, host_session_id, host_runtime_id, host_feature_level)
				VALUES (?, ?, ?, ?, ?, ?)`,
				newHostID, req.Address, now, utils.NullString(req.SessionID), utils.NullString(req.RuntimeID), int(req.FeatureLevel.Normalize()),
			)
			if isConstraintError(err) {
				return zero, components.ErrHostAlreadyRegistered
			} else if err != nil {
				return zero, fmt.Errorf("error inserting host: %w", err)
			}
			activeHostID = newHostID
			reattached = false
		}

		// Check the host's feature level against the cluster floor
		floor, err = s.checkFeatureLevel(ctx, tx, req.FeatureLevel, now)
		if err != nil {
			return zero, err
		}

		// Consume the join token inside the same transaction too
		if req.JoinToken != "" {
			err = s.consumeJoinToken(ctx, tx, req.JoinToken, req.JoinTokenExpiresAt)
			if err != nil {
				return zero, err
			}
		}

		err = s.insertHostActorTypes(ctx, tx, activeHostID, req.ActorTypes, reattached)
		if err != nil {
			return zero, fmt.Errorf("error inserting supported actor types: %w", err)
		}

		hostID = activeHostID
		return zero, nil
	})
	if oErr != nil {
		return components.RegisterHostRes{}, fmt.Errorf("failed to register host: %w", oErr)
	}
	s.floorDirty.Store(false)

	return components.RegisterHostRes{
		HostID:       hostID,
		Reattached:   reattached,
		FeatureFloor: floor,
	}, nil
}

func (s *SQLiteProvider) UpdateActorHost(ctx context.Context, hostID string, req components.UpdateActorHostReq) (components.UpdateActorHostRes, error) {
	var res components.UpdateActorHostRes

	// At this stage, there are three things we can update here (any combination):
	// - The last health check
	// - The list of supported actor types (if non-nil)
	// - The draining flag (only ever set, never cleared)
	if !req.UpdateLastHealthCheck && req.ActorTypes == nil && !req.Draining {
		// Nothing to do/update
		return res, nil
	}

	// If we're only updating the health check, we can skip obtaining a transaction to reduce the DB roundtrips
	if req.UpdateLastHealthCheck && req.ActorTypes == nil && !req.Draining {
		// A retry may repeat an attempt that committed after the caller stopped waiting
		// Skip the redundant write when the last committed health check is already fresh enough
		// A retry that changes the level always writes, so the floor is recomputed even if the earlier attempt committed without getting that far
		if req.Retry && req.FeatureLevel <= 0 {
			// Note: we run this outside of a transaction to avoid 2 extra roundtrips
			// The extra consistency offered by a transaction is not necessary here
			ok, err := s.actorHostHealthCheckedWithin(ctx, hostID, req.SessionID, s.cfg.HealthCheckPolicy().Budget())
			switch {
			case err != nil:
				// Fall through to the write, which produces the definitive answer
				s.log.WarnContext(ctx, "Failed to check whether the last health check is recent, retrying the update", slog.Any("error", err))
			case ok && req.ReturnFeatureFloor:
				// A recent committed health check makes another write unnecessary, but the caller still needs the floor
				var dirty bool
				res.FeatureFloor, dirty, err = s.readFeatureFloor(ctx, s.db)
				if err != nil {
					return res, fmt.Errorf("failed to read the cluster feature floor: %w", err)
				}
				return s.raiseFeatureFloorAfterHealthCheck(ctx, req, dirty, res), nil
			case ok:
				// A recent committed health check makes another write unnecessary
				return s.raiseFeatureFloorAfterHealthCheck(ctx, req, false, res), nil
			}
		}

		floor, dirty, err := s.updateActorHostLastHealthCheck(ctx, hostID, req.SessionID, req.FeatureLevel, req.ReturnFeatureFloor, s.db)
		if err != nil {
			return res, fmt.Errorf("failed to update last health check: %w", err)
		}
		res.FeatureFloor = floor

		return s.raiseFeatureFloorAfterHealthCheck(ctx, req, dirty, res), nil
	}

	type healthCheckState struct {
		floor components.FeatureLevel
		dirty bool
	}
	hc, err := sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (hc healthCheckState, rErr error) {
		// Update the last health check if needed
		if req.UpdateLastHealthCheck {
			hc.floor, hc.dirty, rErr = s.updateActorHostLastHealthCheck(ctx, hostID, req.SessionID, req.FeatureLevel, req.ReturnFeatureFloor, tx)
			if rErr != nil {
				return hc, fmt.Errorf("failed to update last health check: %w", rErr)
			}
		}

		// Mark the host draining, which only applies to a host that is still registered and healthy
		if req.Draining {
			rErr = s.setActorHostDraining(ctx, hostID, req.SessionID, tx)
			if rErr != nil {
				return hc, fmt.Errorf("failed to mark host draining: %w", rErr)
			}
		}

		// Also update the list of supported actor types if non-nil
		// Note that a nil list means "do not update", while an empty, non-nil list causes the removal of all supported actor types
		if req.ActorTypes != nil {
			// When updating actor types without updating health check or draining, we need to verify the host exists and is healthy
			if !req.UpdateLastHealthCheck && !req.Draining {
				now := s.clock.Now().UnixMilli()
				queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
				defer cancel()
				var ok bool
				// #nosec G202 -- the only concatenated value is the static table prefix, not user input
				rErr = tx.QueryRowContext(queryCtx,
					`SELECT EXISTS (
						SELECT 1 FROM `+s.tablePrefix+`hosts
						WHERE
							host_id = ?
							AND (? = '' OR host_session_id = ?)
							AND host_last_health_check >= ?
					)`,
					hostID,
					req.SessionID,
					req.SessionID,
					now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
				).Scan(&ok)
				if rErr != nil {
					return hc, fmt.Errorf("error checking host health: %w", rErr)
				}
				if !ok {
					if req.SessionID != "" {
						return hc, s.updateHostMissError(ctx, tx, hostID, req.SessionID, now)
					}

					// Host doesn't exist, or exists but is un-healthy
					return hc, components.ErrHostUnregistered
				}
			}

			// Replace all supported actor types for the host
			rErr = s.insertHostActorTypes(ctx, tx, hostID, req.ActorTypes, true)
			if rErr != nil {
				return hc, fmt.Errorf("error inserting supported actor types: %w", rErr)
			}
		}

		return hc, nil
	})
	if err != nil {
		return res, fmt.Errorf("failed to update host: %w", err)
	}
	res.FeatureFloor = hc.floor

	if !req.UpdateLastHealthCheck {
		return res, nil
	}
	return s.raiseFeatureFloorAfterHealthCheck(ctx, req, hc.dirty, res), nil
}

// raiseFeatureFloorAfterHealthCheck recomputes the cluster feature floor after a committed health check that changed the host's level or saw a pending recomputation
// Crashed members whose leases expire without unregistering are not polled here: they hold the stored floor until a member joins, unregisters, or reports a higher level
// The health check already succeeded, so a failed recompute is logged and marked for retry on the next health check or membership renewal
func (s *SQLiteProvider) raiseFeatureFloorAfterHealthCheck(ctx context.Context, req components.UpdateActorHostReq, dirty bool, res components.UpdateActorHostRes) components.UpdateActorHostRes {
	if req.FeatureLevel <= 0 && !dirty && !s.floorDirty.Load() {
		return res
	}

	floor, err := s.RaiseFeatureFloor(ctx)
	if err != nil {
		s.log.WarnContext(ctx, "Failed to recompute the cluster feature floor after a host health check", slog.Any("error", err))
		return res
	}
	if req.ReturnFeatureFloor {
		res.FeatureFloor = floor
	}
	return res
}

// actorHostHealthCheckedWithin reports whether the host's last health check is within window and the host is still admitted to the cluster
// The predicates match those of updateActorHostLastHealthCheck so a positive result is one the update would have accepted
func (s *SQLiteProvider) actorHostHealthCheckedWithin(ctx context.Context, hostID string, sessionID string, window time.Duration) (bool, error) {
	now := s.clock.Now().UnixMilli()

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var ok bool
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := s.db.QueryRowContext(queryCtx,
		`SELECT EXISTS (
			SELECT 1 FROM `+s.tablePrefix+`hosts
			WHERE
				host_id = ?
				AND (? = '' OR host_session_id = ?)
				AND host_last_health_check >= ?
				AND NOT EXISTS (
					SELECT 1 FROM `+s.tablePrefix+`cluster_config
					WHERE cluster_config_id = 1
						AND exclusive_expires_at >= ?
				)
		)`,
		hostID,
		sessionID,
		sessionID,
		now-window.Milliseconds(),
		now,
	).Scan(&ok)
	if err != nil {
		return false, fmt.Errorf("error executing query: %w", err)
	}

	return ok, nil
}

// updateActorHostLastHealthCheck updates a host's health check timestamp and, when level is above the baseline level 0, its feature level
// When returnFloor is true, the same statement also reads the cluster feature floor and whether a recomputation is pending
func (s *SQLiteProvider) updateActorHostLastHealthCheck(ctx context.Context, hostID string, sessionID string, level components.FeatureLevel, returnFloor bool, db querier) (components.FeatureLevel, bool, error) {
	now := s.clock.Now().UnixMilli()

	var levelArg sql.NullInt64
	if level > 0 {
		levelArg = sql.NullInt64{Int64: int64(level.Normalize()), Valid: true}
	}

	// Read the floor only when the caller asked for it, so callers already at the latest level don't pay for the lookup
	// The second column reports whether the floor is dirty or has a settled pending raise to commit
	returningExpr := "0, 0"
	returningArgs := []any{}
	if returnFloor {
		returningExpr = `coalesce((SELECT feature_floor FROM ` + s.tablePrefix + `cluster_config WHERE cluster_config_id = 1), 0), ` + s.featureFloorDueExpr()
		returningArgs = append(returningArgs, s.featureFloorDueCutoff(now))
	}

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var (
		floor int
		dirty int
	)
	// #nosec G202 -- the only concatenated values are the static table prefix and static expressions, not user input
	err := db.
		QueryRowContext(queryCtx,
			`UPDATE `+s.tablePrefix+`hosts
		SET
			host_last_health_check = ?,
			host_feature_level = coalesce(?, host_feature_level)
		WHERE
			host_id = ?
			AND (? = '' OR host_session_id = ?)
			AND host_last_health_check >= ?
			AND NOT EXISTS (
				SELECT 1 FROM `+s.tablePrefix+`cluster_config
				WHERE cluster_config_id = 1
					AND exclusive_expires_at >= ?
			)
		RETURNING `+returningExpr,
			append([]any{
				now,
				levelArg,
				hostID,
				sessionID,
				sessionID,
				now - s.cfg.HostHealthCheckDeadline.Milliseconds(),
				now,
			}, returningArgs...)...,
		).
		Scan(&floor, &dirty)

	// No returned row means no row was updated
	// Because we added a check for the last health check, if the host hadn't been updated in too long, it may have been considered unhealthy already
	// A live exclusive-access lease also blocks the update, which is how a locked cluster evicts running hosts: the failed health check surfaces as ErrHostUnregistered and the host shuts down
	if errors.Is(err, sql.ErrNoRows) {
		if sessionID != "" {
			return 0, false, s.updateHostMissError(ctx, db, hostID, sessionID, now)
		}

		return 0, false, components.ErrHostUnregistered
	} else if err != nil {
		return 0, false, fmt.Errorf("error executing query: %w", mapFeatureLevelError(err))
	}

	return components.FeatureLevel(floor), dirty != 0, nil
}

// setActorHostDraining marks a registered, healthy host as draining
func (s *SQLiteProvider) setActorHostDraining(ctx context.Context, hostID string, sessionID string, db querier) error {
	now := s.clock.Now().UnixMilli()

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	res, err := db.ExecContext(queryCtx,
		`UPDATE `+s.tablePrefix+`hosts
		SET host_draining = 1, host_drain_token = ''
		WHERE
			host_id = ?
			AND (? = '' OR host_session_id = ?)
			AND host_last_health_check >= ?`,
		hostID,
		sessionID,
		sessionID,
		now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
	)
	if err != nil {
		return fmt.Errorf("error executing query: %w", err)
	}

	// No row means the host does not exist, is unhealthy, or is now owned by a different session
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("error counting affected rows: %w", err)
	}
	if affected == 0 {
		if sessionID != "" {
			return s.updateHostMissError(ctx, db, hostID, sessionID, now)
		}

		return components.ErrHostUnregistered
	}

	return nil
}

// updateHostMissError distinguishes a healthy host owned by another session (ErrHostSuperseded) from an unregistered, unhealthy, or cluster-locked host (ErrHostUnregistered)
func (s *SQLiteProvider) updateHostMissError(ctx context.Context, db querier, hostID string, sessionID string, now int64) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var superseded bool
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := db.QueryRowContext(queryCtx,
		`SELECT EXISTS (
			SELECT 1 FROM `+s.tablePrefix+`hosts
			WHERE
				host_id = ?
				AND host_last_health_check >= ?
				AND (host_session_id IS NULL OR host_session_id != ?)
		)`,
		hostID,
		now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
		sessionID,
	).Scan(&superseded)
	if err != nil {
		return fmt.Errorf("error checking host session ownership: %w", err)
	}

	if superseded {
		return components.ErrHostSuperseded
	}
	return components.ErrHostUnregistered
}

func (s *SQLiteProvider) UnregisterHost(ctx context.Context, hostID string, opts components.UnregisterHostOpts) error {
	// Deleting from the hosts table cascades to active_actors, so clearing expired alarm leases and deleting the host share one transaction
	// Returning hostActive with a nil error commits the garbage-collection delete of an unhealthy host before surfacing ErrHostUnregistered below
	hostActive, err := sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (bool, error) {
		now := s.clock.Now().UnixMilli()
		rErr := s.clearExpiredAlarmLeases(ctx, tx, now)
		if rErr != nil {
			return false, rErr
		}

		queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		var active bool
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		rErr = tx.
			QueryRowContext(queryCtx,
				`DELETE FROM `+s.tablePrefix+`hosts
				WHERE
					host_id = ?
					AND (? = '' OR host_session_id = ?)
				RETURNING host_last_health_check >= ?`,
				hostID,
				opts.SessionID,
				opts.SessionID,
				now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
			).
			Scan(&active)
		if errors.Is(rErr, sql.ErrNoRows) {
			// Nothing was deleted: tell a registration owned by another session apart from one that does not exist
			if opts.SessionID != "" {
				return false, s.unregisterHostMissError(ctx, tx, hostID)
			}
			return false, components.ErrHostUnregistered
		} else if rErr != nil {
			return false, fmt.Errorf("error executing query: %w", rErr)
		}

		return active, nil
	})
	if err != nil {
		return err
	}

	// Recompute the cluster feature floor now that the host has been removed
	_, err = s.RaiseFeatureFloor(ctx)
	if err != nil {
		s.log.WarnContext(ctx, "Failed to recompute the cluster feature floor after unregistering a host", slog.Any("error", err))
	}

	// If hostActive is false, there was a host, but it was unhealthy
	// In this case too, we return ErrHostUnregistered, because what we just did was essentially a "garbage collection"
	if !hostActive {
		return components.ErrHostUnregistered
	}

	return nil
}

// unregisterHostMissError returns the error for a conditional UnregisterHost that deleted nothing
// A host that still exists is owned by a different session, while a missing one was already unregistered
func (s *SQLiteProvider) unregisterHostMissError(ctx context.Context, db querier, hostID string) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	var exists bool
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err := db.
		QueryRowContext(queryCtx,
			`SELECT EXISTS (SELECT 1 FROM `+s.tablePrefix+`hosts WHERE host_id = ?)`,
			hostID,
		).
		Scan(&exists)
	switch {
	case err != nil:
		return fmt.Errorf("error checking host existence: %w", err)
	case exists:
		return components.ErrHostSuperseded
	default:
		return components.ErrHostUnregistered
	}
}

func (s *SQLiteProvider) ListHosts(ctx context.Context) ([]components.HostInfo, error) {
	now := s.clock.Now().UnixMilli()

	// Select only hosts whose last health check is within the deadline, so unhealthy hosts that have not been garbage-collected yet are excluded
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	rows, err := s.db.QueryContext(queryCtx,
		`SELECT host_id, host_address, host_last_health_check, coalesce(host_feature_level, 0)
		FROM `+s.tablePrefix+`hosts
		WHERE host_last_health_check >= ?`,
		now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
	)
	if err != nil {
		return nil, fmt.Errorf("error querying hosts: %w", err)
	}
	defer rows.Close()

	// Read each host row
	hosts := make([]components.HostInfo, 0)
	for rows.Next() {
		var (
			h             components.HostInfo
			healthCheckMs int64
		)
		err = rows.Scan(&h.HostID, &h.Address, &healthCheckMs, &h.FeatureLevel)
		if err != nil {
			return nil, fmt.Errorf("error scanning host row: %w", err)
		}

		// Convert the stored Unix-milliseconds timestamp back to a time.Time
		h.LastHealthCheck = time.UnixMilli(healthCheckMs)

		hosts = append(hosts, h)
	}

	// Surface any error encountered while iterating the result set
	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("error reading host rows: %w", err)
	}

	return hosts, nil
}

func (s *SQLiteProvider) lookupActiveActor(ctx context.Context, ref ref.ActorRef, hosts []string) (components.LookupActorRes, error) {
	now := s.clock.Now().UnixMilli()

	params := make([]any, 0, len(hosts)+3)
	params = append(params,
		ref.ActorType, ref.ActorID, now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
	)

	// Build host restrictions clause
	hostClause, params := buildLookupActorHostClause(hosts, params)

	// #nosec G202 -- the only concatenated values are the static table prefix and an internally-built host clause, not user input
	q := `
		SELECT
			h.host_id, h.host_address, aa.actor_idle_timeout
		FROM ` + s.tablePrefix + `active_actors AS aa
		JOIN ` + s.tablePrefix + `hosts AS h ON
			aa.host_id = h.host_id
		WHERE
			aa.actor_type = ?
			AND aa.actor_id = ?
			AND h.host_last_health_check >= ?
			` + hostClause + `
		LIMIT 1`

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var (
		res           components.LookupActorRes
		idleTimeoutMs int64
	)

	err := s.db.
		QueryRowContext(queryCtx, q, params...).
		Scan(&res.HostID, &res.Address, &idleTimeoutMs)

	switch {
	case errors.Is(err, sql.ErrNoRows):
		// If no row was retrieved, the actor is currently not active or not active on the host list
		return components.LookupActorRes{}, components.ErrNoActor
	case err != nil:
		// Query error
		return res, fmt.Errorf("error looking up actor: %w", err)
	default:
		// We have an active actor
		res.IdleTimeout = time.Duration(idleTimeoutMs) * time.Millisecond
		return res, nil
	}
}

func (s *SQLiteProvider) LookupActor(ctx context.Context, ref ref.ActorRef, opts components.LookupActorOpts) (components.LookupActorRes, error) {
	// If we only want actors that are already active, use a simpler path
	if opts.ActiveOnly {
		return s.lookupActiveActor(ctx, ref, opts.Hosts)
	}

	return sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (res components.LookupActorRes, err error) {
		return s.lookupActorInTransaction(ctx, tx, ref, opts.Hosts, time.Time{})
	})
}

// lookupActorInTransaction resolves or creates an actor placement using the caller's transaction
func (s *SQLiteProvider) lookupActorInTransaction(ctx context.Context, tx *sql.Tx, ref ref.ActorRef, hosts []string, activationTime time.Time) (res components.LookupActorRes, err error) {
	now := s.clock.Now().UnixMilli()
	actorActivation := now
	if !activationTime.IsZero() && activationTime.UnixMilli() > actorActivation {
		actorActivation = activationTime.UnixMilli()
	}

	params := make([]any, 0, len(hosts)+8)
	params = append(params,
		// Parameters for existing_actor CTE
		ref.ActorType, ref.ActorID, now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
		// Parameters for available_host CTE
		ref.ActorType, now-s.cfg.HostHealthCheckDeadline.Milliseconds(),
	)

	// Build host restrictions clause
	hostClause, params := buildLookupActorHostClause(hosts, params)

	// Parameters for insert_new_actor CTE
	params = append(params,
		ref.ActorType, ref.ActorID, actorActivation,
	)

	// How this query works:
	//
	// 1. existing_actor:
	//    This CTE checks for an active actor on a healthy host.
	//    This will return a row with "found_existing = 1" if the actor is active and the host it's on is healthy.
	//    Note we don't apply a host filter (if any) here, to avoid the actor being considered as inactive (and replaced later in the query)
	//    We will need to filter the result in the Go code at the end.
	// 2. available_host:
	//    This CTE selects a host with capacity to activate the actor on. It considers host filters (if any) too.
	//    A draining host is never selected, although an actor that is already active on one is still returned by existing_actor.
	//    Note the `NOT EXISTS (SELECT 1 FROM existing_actor)` clause, which means the CTE will return 0 rows if existing_actor found something previously.
	// 3. actor_to_use:
	//    This CTE combines the results of existing_actor and available_host in a UNION.
	//    Because available_host doesn't return anything if there was an existing actor, this CTE will return *at most* one row (it could be zero if there's no existing actor, and if no host is available).
	// 4. Insert into the temporary table:
	//    We insert the result of actor_to_use (including whether it was previously active or not) into the temporary table.
	//    We need to do this because in SQLite we cannot have an INSERT (or REPLACE) query inside a CTE.
	// 5. Activate a new actor if needed:
	//    The REPLACE query activates a new actor if there's one with "found_existing = 0" in the temporary table.
	//    We perform an upsert query here. This is because the actor (with same type and ID) may already be present in the table, where it's active on a host that has failed but hasn't been garbage-collected yet.
	// 6. Return the result:
	//    Finally, we return the result from the lookup_result table.
	//    Note the "lookup_result" temporary table is connection-local and thus not prefixed
	// #nosec G202 -- the only concatenated values are the static table prefix and an internally-built host clause, not user input
	q := `
	PRAGMA temp_store = MEMORY;

	CREATE TEMPORARY TABLE IF NOT EXISTS lookup_result (
		host_id text NOT NULL,
		host_address text NOT NULL,
		actor_idle_timeout integer NOT NULL,
		found_existing integer NOT NULL
	) STRICT;

	DELETE FROM lookup_result;

	WITH
		existing_actor AS (
			SELECT 
				h.host_id,
				h.host_address,
				aa.actor_idle_timeout,
				1 AS found_existing
			FROM ` + s.tablePrefix + `active_actors AS aa
			JOIN ` + s.tablePrefix + `hosts AS h ON
				aa.host_id = h.host_id
			WHERE
				aa.actor_type = ?
				AND aa.actor_id = ?
				AND h.host_last_health_check >= ?
			LIMIT 1
		),
		available_host AS (
			SELECT 
				h.host_id,
				h.host_address,
				hat.actor_idle_timeout,
				0 AS found_existing
			FROM ` + s.tablePrefix + `hosts AS h
			INNER JOIN ` + s.tablePrefix + `host_actor_types AS hat ON
				h.host_id = hat.host_id
			LEFT JOIN ` + s.tablePrefix + `host_active_actor_count AS haac ON
				h.host_id = haac.host_id
				AND hat.actor_type = haac.actor_type
			WHERE 
				NOT EXISTS (SELECT 1 FROM existing_actor)
				AND hat.actor_type = ?
				AND h.host_last_health_check >= ?
				AND h.host_draining = 0
				AND (
					hat.actor_concurrency_limit = 0
					OR COALESCE(haac.active_count, 0) < hat.actor_concurrency_limit
				)
				` + hostClause + `
			ORDER BY random()
			LIMIT 1
		),
		actor_to_use AS (
			SELECT host_id, host_address, actor_idle_timeout, found_existing 
			FROM existing_actor

			UNION ALL

			SELECT host_id, host_address, actor_idle_timeout, found_existing 
			FROM available_host
		)
	INSERT INTO lookup_result (host_id, host_address, actor_idle_timeout, found_existing)
	SELECT host_id, host_address, actor_idle_timeout, found_existing
	FROM actor_to_use;

	REPLACE INTO ` + s.tablePrefix + `active_actors (actor_type, actor_id, host_id, actor_idle_timeout, actor_activation)
	SELECT ?, ?, host_id, actor_idle_timeout, ?
	FROM lookup_result
	WHERE
		found_existing = 0
		AND host_id IS NOT NULL;

	SELECT host_id, host_address, actor_idle_timeout
	FROM lookup_result
	WHERE host_id IS NOT NULL;`

	err = s.clearExpiredAlarmLeases(ctx, tx, now)
	if err != nil {
		return components.LookupActorRes{}, err
	}

	// Single atomic query that:
	// 1. First checks for existing active actor on healthy host
	// 2. If not found, finds available host and atomically inserts the actor
	// 3. Returns the result (either existing or newly created)
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var idleTimeoutMs int64
	err = tx.
		QueryRowContext(queryCtx, q, params...).
		Scan(&res.HostID, &res.Address, &idleTimeoutMs)

	switch {
	case errors.Is(err, sql.ErrNoRows):
		// If no row was retrieved, the actor is currently not active and not activable
		return components.LookupActorRes{}, components.ErrNoHost
	case err != nil:
		// Query error
		return res, fmt.Errorf("error looking up actor: %w", err)
	default:
		// We have an active actor
		res.IdleTimeout = time.Duration(idleTimeoutMs) * time.Millisecond

		// However, the query did not enforce conditions such as host restrictions, so we need to check that
		if len(hosts) > 0 {
			if slices.Contains(hosts, res.HostID) {
				// The host is one of those in the allowlist, so we can return the row
				return res, nil
			}

			// The actor is active on a host that was not allowed, so we return ErrNoHost
			// Note we return a new struct to avoid returning data in addition to the error
			return components.LookupActorRes{}, components.ErrNoHost
		}

		// No host restrictions, so we're good to return the actor
		return res, nil
	}
}

func (s *SQLiteProvider) RemoveActor(ctx context.Context, ref ref.ActorRef, opts components.RemoveActorOpts) error {
	// Clearing expired alarm leases and deleting the active_actors row run in one transaction so no lease expires between the two statements
	removed, err := sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (bool, error) {
		now := s.clock.Now().UnixMilli()
		rErr := s.clearExpiredAlarmLeases(ctx, tx, now)
		if rErr != nil {
			return false, rErr
		}

		queryCtx, queryCancel := context.WithTimeout(ctx, s.timeout)
		defer queryCancel()

		var res sql.Result
		if opts.HostID != "" {
			// #nosec G202 -- the only concatenated value is the static table prefix, not user input
			res, rErr = tx.ExecContext(queryCtx,
				`DELETE FROM `+s.tablePrefix+`active_actors
				WHERE actor_type = ? AND actor_id = ? AND host_id = ?`,
				ref.ActorType, ref.ActorID, opts.HostID,
			)
		} else {
			// #nosec G202 -- the only concatenated value is the static table prefix, not user input
			res, rErr = tx.ExecContext(queryCtx,
				`DELETE FROM `+s.tablePrefix+`active_actors
				WHERE actor_type = ? AND actor_id = ?`,
				ref.ActorType, ref.ActorID,
			)
		}
		if rErr != nil {
			return false, fmt.Errorf("error removing actor: %w", rErr)
		}

		count, rErr := res.RowsAffected()
		if rErr != nil {
			return false, fmt.Errorf("error counting affected rows: %w", rErr)
		}

		return count > 0, nil
	})
	if err != nil {
		return err
	}
	if !removed {
		return components.ErrNoActor
	}

	return nil
}

// clearExpiredAlarmLeases drops lease IDs on already-expired alarms before active_actors deletions run, so the AFTER DELETE trigger only retains lease IDs for leases that were live when interrupted
func (s *SQLiteProvider) clearExpiredAlarmLeases(ctx context.Context, db querier, now int64) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := db.ExecContext(queryCtx,
		`UPDATE `+s.tablePrefix+`alarms
		SET alarm_lease_id = NULL, alarm_lease_expiration_time = NULL
		WHERE alarm_lease_expiration_time IS NOT NULL AND alarm_lease_expiration_time < ?`,
		now,
	)
	if err != nil {
		return fmt.Errorf("error clearing expired alarm leases: %w", err)
	}

	return nil
}

func buildLookupActorHostClause(hosts []string, params []any) (string, []any) {
	if len(hosts) == 0 {
		return "", params
	}

	hostClause := strings.Builder{}
	hostClause.Grow(len("AND h.host_id IN (") + (len(hosts) * 2) + len(")"))

	hostClause.WriteString("AND h.host_id IN (")
	for i, host := range hosts {
		params = append(params, host)
		if i > 0 {
			hostClause.WriteString(",")
		}
		hostClause.WriteString("?")
	}
	hostClause.WriteString(")")

	return hostClause.String(), params
}

// consumeJoinToken records a join token as consumed to prevent replay, pruning expired rows first
func (s *SQLiteProvider) consumeJoinToken(ctx context.Context, tx *sql.Tx, joinToken string, expiresAt time.Time) error {
	now := s.clock.Now().UnixMilli()

	// Lazily delete expired join tokens to keep the table tidy without a background job
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err := tx.ExecContext(queryCtx, `DELETE FROM `+s.tablePrefix+`consumed_join_tokens WHERE expires_at < ?`, now)
	if err != nil {
		return fmt.Errorf("error pruning expired join tokens: %w", err)
	}

	// Insert the token
	queryCtx, cancel = context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	_, err = tx.ExecContext(queryCtx,
		`INSERT INTO `+s.tablePrefix+`consumed_join_tokens (join_token, expires_at)
		VALUES (?, ?)`,
		joinToken, expiresAt.UnixMilli(),
	)
	if isConstraintError(err) {
		// A unique-constraint violation means the same token was already used
		return components.ErrJoinTokenAlreadyConsumed
	} else if err != nil {
		return fmt.Errorf("error consuming join token: %w", err)
	}
	return nil
}

// insertHostActorTypes inserts the supported actor types for a host
// When deleteExisting is true, all existing actor types for the host are removed first, so the host's supported types are replaced rather than appended
func (s *SQLiteProvider) insertHostActorTypes(ctx context.Context, tx *sql.Tx, hostID string, actorTypes []components.ActorHostType, deleteExisting bool) error {
	if deleteExisting {
		err := s.clearExpiredAlarmLeases(ctx, tx, s.clock.Now().UnixMilli())
		if err != nil {
			return err
		}

		queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		_, err = tx.ExecContext(queryCtx,
			`DELETE FROM `+s.tablePrefix+`host_actor_types WHERE host_id = ?`,
			hostID,
		)
		if err != nil {
			return fmt.Errorf("error removing existing actor types: %w", err)
		}
	}

	if len(actorTypes) > 0 {
		// Build the query
		// The table prefix is written as its own segment so there's no SQL string concatenation to flag
		q := strings.Builder{}
		q.WriteString(`INSERT INTO `)
		q.WriteString(s.tablePrefix)
		q.WriteString(
			`host_actor_types
				(host_id, actor_type, actor_idle_timeout, actor_concurrency_limit, completed_job_retention, dead_lettered_job_retention)
			VALUES `,
		)
		q.Grow(len(actorTypes) * len("(?,?,?,?,?,?),"))

		// Retentions are stored as signed milliseconds, like the idle timeout
		args := make([]any, 0, len(actorTypes)*6)
		for i, t := range actorTypes {
			args = append(args,
				hostID,
				t.ActorType,
				t.IdleTimeout.Milliseconds(),
				t.ConcurrencyLimit,
				utils.RetentionMilliseconds(t.CompletedJobRetention),
				utils.RetentionMilliseconds(t.DeadLetteredJobRetention),
			)

			if i > 0 {
				q.WriteRune(',')
			}
			q.WriteString("(?,?,?,?,?,?)")
		}

		queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		_, err := tx.ExecContext(queryCtx, q.String(), args...)
		if err != nil {
			return fmt.Errorf("error executing query: %w", err)
		}
	}

	if deleteExisting {
		// Drop any active placements on this host whose actor type is no longer supported after the replacement
		queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		// #nosec G202 -- the only concatenated values are static table prefixes, not user input
		_, err := tx.ExecContext(queryCtx,
			`DELETE FROM `+s.tablePrefix+`active_actors
			WHERE host_id = ?
				AND NOT EXISTS (
					SELECT 1 FROM `+s.tablePrefix+`host_actor_types AS hat
					WHERE hat.host_id = `+s.tablePrefix+`active_actors.host_id
						AND hat.actor_type = `+s.tablePrefix+`active_actors.actor_type
				)`,
			hostID,
		)
		if err != nil {
			return fmt.Errorf("error removing unsupported active actors: %w", err)
		}
	}

	return nil
}
