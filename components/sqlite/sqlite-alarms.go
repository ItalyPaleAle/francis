package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"
	"uuid"

	sqltransactions "github.com/italypaleale/go-sql-utils/transactions/sql"

	"github.com/italypaleale/francis/components"
	"github.com/italypaleale/francis/internal/ref"
)

func (s *SQLiteProvider) GetAlarm(ctx context.Context, req ref.AlarmRef) (res components.GetAlarmRes, err error) {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var (
		dueTime   int64
		interval  *string
		cron      *string
		jobMethod *string
		kind      string
		ttlTime   *int64
	)
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err = s.db.
		QueryRowContext(queryCtx, `
			SELECT
				alarm_due_time, alarm_interval, alarm_cron, alarm_data, alarm_ttl_time, alarm_kind, job_method
			FROM `+s.tablePrefix+`alarms
			WHERE
				actor_type = ?
				AND actor_id = ?
				AND alarm_name = ?
				AND alarm_kind = 'alarm'`,
			req.ActorType, req.ActorID, req.Name,
		).
		Scan(&dueTime, &interval, &cron, &res.Data, &ttlTime, &kind, &jobMethod)

	if errors.Is(err, sql.ErrNoRows) {
		return res, components.ErrNoAlarm
	} else if err != nil {
		return res, fmt.Errorf("error executing query: %w", err)
	}

	res.DueTime = time.UnixMilli(dueTime)
	if interval != nil {
		res.Interval = *interval
	}
	if cron != nil {
		res.Cron = *cron
	}
	res.Kind = components.AlarmKind(kind)
	if jobMethod != nil {
		res.JobMethod = *jobMethod
	}
	if ttlTime != nil {
		res.TTL = new(time.UnixMilli(*ttlTime))
	}

	return res, nil
}

type setAlarmResult struct {
	alarmID             string
	dueTime             int64
	leaseID             *string
	leaseExpirationTime *int64
}

func (s *SQLiteProvider) SetAlarm(ctx context.Context, alarmRef ref.AlarmRef, req components.SetAlarmReq) (*ref.AlarmLease, error) {
	var (
		interval *string
		ttlTime  *int64
	)
	if req.Interval != "" {
		interval = &req.Interval
	}
	if req.TTL != nil {
		ttlTime = new(req.TTL.UnixMilli())
	}

	if req.Data != nil && len(req.Data) == 0 {
		req.Data = nil
	}

	alarmID := uuid.NewV7().String()

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// Trying to acquire a lease requires using the slower path
	// We skip that when there are no allowed hosts or when the local clock places the alarm outside of the fetch-ahead interval
	if len(req.LeaseImmediate) > 0 && !req.DueTime.After(s.clock.Now().Add(s.cfg.AlarmsFetchAheadInterval)) {
		return s.setAndLeaseAlarm(queryCtx, alarmRef, req, alarmID, interval, ttlTime)
	}

	// The fast path uses the same upsert but ignores the returned row
	_, _, err := s.setAlarm(queryCtx, s.db, alarmRef, req, alarmID, interval, ttlTime)
	if err != nil {
		return nil, err
	}
	return nil, nil
}

// setAlarm stores or replaces an alarm through either a database handle or an existing transaction
func (s *SQLiteProvider) setAlarm(ctx context.Context, q querier, alarmRef ref.AlarmRef, req components.SetAlarmReq, alarmID string, interval *string, ttlTime *int64) (res setAlarmResult, returned bool, err error) {
	// Store or replace the alarm while preserving a lease when the properties are identical
	// Return the resulting row directly so inserts and replacements need no follow-up query
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err = q.
		QueryRowContext(ctx,
			`INSERT INTO `+s.tablePrefix+`alarms
				(alarm_id, actor_type, actor_id, alarm_name,
				alarm_due_time, alarm_interval, alarm_ttl_time, alarm_data,
				alarm_kind, alarm_lease_id, alarm_lease_expiration_time)
			VALUES
				(?, ?, ?, ?, ?, ?, ?, ?, 'alarm', NULL, NULL)
			ON CONFLICT (alarm_kind, actor_type, actor_id, alarm_name) DO UPDATE SET
				alarm_id = EXCLUDED.alarm_id,
				alarm_due_time = EXCLUDED.alarm_due_time,
				alarm_interval = EXCLUDED.alarm_interval,
				alarm_ttl_time = EXCLUDED.alarm_ttl_time,
				alarm_data = EXCLUDED.alarm_data,
				alarm_lease_id = NULL,
				alarm_lease_expiration_time = NULL
			WHERE
				`+s.tablePrefix+`alarms.alarm_due_time != EXCLUDED.alarm_due_time
				OR `+s.tablePrefix+`alarms.alarm_interval IS NOT EXCLUDED.alarm_interval
				OR `+s.tablePrefix+`alarms.alarm_ttl_time IS NOT EXCLUDED.alarm_ttl_time
				OR `+s.tablePrefix+`alarms.alarm_data IS NOT EXCLUDED.alarm_data
			RETURNING alarm_id, alarm_due_time, alarm_lease_id, alarm_lease_expiration_time`,
			alarmID, alarmRef.ActorType, alarmRef.ActorID, alarmRef.Name,
			req.DueTime.UnixMilli(), interval, ttlTime, req.Data,
		).
		Scan(&res.alarmID, &res.dueTime, &res.leaseID, &res.leaseExpirationTime)
	if errors.Is(err, sql.ErrNoRows) {
		return res, false, nil
	} else if err != nil {
		return res, false, fmt.Errorf("failed to create alarm: %w", err)
	}
	return res, true, nil
}

// setAndLeaseAlarm atomically stores, places, and leases an alarm
func (s *SQLiteProvider) setAndLeaseAlarm(ctx context.Context, alarmRef ref.AlarmRef, req components.SetAlarmReq, alarmID string, interval *string, ttlTime *int64) (*ref.AlarmLease, error) {
	return sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) (*ref.AlarmLease, error) {
		// Store the alarm and capture its current lease state in the same statement
		stored, returned, err := s.setAlarm(ctx, tx, alarmRef, req, alarmID, interval, ttlTime)
		if err != nil {
			return nil, err
		}
		if !returned {
			// SQLite suppresses RETURNING for an identical upsert, so inspect the unchanged row while still holding the write transaction
			// #nosec G202 -- the only concatenated value is the static table prefix, not user input
			err = tx.
				QueryRowContext(ctx,
					`SELECT alarm_id, alarm_due_time, alarm_lease_id, alarm_lease_expiration_time
					FROM `+s.tablePrefix+`alarms
					WHERE actor_type = ? AND actor_id = ? AND alarm_name = ? AND alarm_kind = 'alarm'`,
					alarmRef.ActorType, alarmRef.ActorID, alarmRef.Name,
				).
				Scan(&stored.alarmID, &stored.dueTime, &stored.leaseID, &stored.leaseExpirationTime)
			if err != nil {
				return nil, fmt.Errorf("failed to inspect unchanged alarm: %w", err)
			}
		}

		// Reject rows that became ineligible before actor placement
		now := s.clock.Now()
		if stored.dueTime > now.Add(s.cfg.AlarmsFetchAheadInterval).UnixMilli() {
			// Alarm is not due within the lookahead interval
			return nil, nil
		}
		if stored.leaseID != nil && stored.leaseExpirationTime != nil && *stored.leaseExpirationTime >= now.UnixMilli() {
			// Alarm is already leased
			return nil, nil
		}

		// Place the actor only on one of the hosts connected to the requesting runtime
		_, err = s.lookupActorInTransaction(ctx, tx, alarmRef.ActorRef(), req.LeaseImmediate, time.UnixMilli(stored.dueTime))
		if errors.Is(err, components.ErrNoHost) {
			return nil, nil
		} else if err != nil {
			return nil, fmt.Errorf("failed to place alarm actor: %w", err)
		}

		// Acquire the lease before committing the alarm and actor placement
		storedLeaseIDValue := uuid.NewV7().String()
		// #nosec G202 -- the only concatenated value is the static table prefix, not user input
		err = tx.
			QueryRowContext(ctx,
				`UPDATE `+s.tablePrefix+`alarms
				SET alarm_lease_id = ?, alarm_lease_expiration_time = ?
				WHERE
					alarm_id = ?
					AND (
						alarm_lease_id IS NULL
						OR alarm_lease_expiration_time IS NULL
						OR alarm_lease_expiration_time < ?
					)
				RETURNING alarm_lease_id`,
				storedLeaseIDValue, now.Add(s.cfg.AlarmsLeaseDuration).UnixMilli(),
				stored.alarmID, now.UnixMilli(),
			).
			Scan(&storedLeaseIDValue)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		} else if err != nil {
			return nil, fmt.Errorf("failed to lease alarm: %w", err)
		}

		return ref.NewAlarmLease(alarmRef, stored.alarmID, time.UnixMilli(stored.dueTime), storedLeaseIDValue), nil
	})
}

func (s *SQLiteProvider) DeleteAlarm(ctx context.Context, ref ref.AlarmRef) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	res, err := s.db.ExecContext(queryCtx,
		`DELETE FROM `+s.tablePrefix+`alarms
		WHERE
			actor_type = ?
			AND actor_id = ?
			AND alarm_name = ?
			AND alarm_kind = 'alarm'`,
		ref.ActorType, ref.ActorID, ref.Name,
	)
	if err != nil {
		return fmt.Errorf("error executing query: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("error counting affected rows: %w", err)
	}
	if affected == 0 {
		return components.ErrNoAlarm
	}

	return nil
}

func (s *SQLiteProvider) FetchAndLeaseUpcomingAlarms(ctx context.Context, req components.FetchAndLeaseUpcomingAlarmsReq) ([]*ref.AlarmLease, error) {
	// If there's no host, return an empty list
	if len(req.Hosts) == 0 {
		return nil, nil
	}

	return sqltransactions.ExecuteInTransaction(ctx, s.log, s.db, func(ctx context.Context, tx *sql.Tx) ([]*ref.AlarmLease, error) {
		fetcher := newUpcomingAlarmFetcher(tx, s, &req)

		res, err := fetcher.FetchUpcoming(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to fetch upcoming alarms: %w", err)
		}

		return res, nil
	})
}

func (s *SQLiteProvider) GetLeasedAlarm(ctx context.Context, lease *ref.AlarmLease) (res components.GetLeasedAlarmRes, err error) {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var (
		dueTime   int64
		interval  *string
		cron      *string
		jobMethod *string
		kind      string
		ttlTime   *int64
	)
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	err = s.db.
		QueryRowContext(queryCtx, `
			SELECT
				actor_type, actor_id, alarm_name, alarm_data,
				alarm_due_time, alarm_interval, alarm_cron, alarm_ttl_time, alarm_kind, job_method
			FROM `+s.tablePrefix+`alarms
			WHERE
				alarm_id = ?
				AND alarm_lease_id = ?
				AND alarm_lease_expiration_time IS NOT NULL
				AND alarm_lease_expiration_time >= ?`,
			lease.Key(), lease.LeaseID(), s.clock.Now().UnixMilli(),
		).
		Scan(
			&res.ActorType, &res.ActorID, &res.Name, &res.Data,
			&dueTime, &interval, &cron, &ttlTime, &kind, &jobMethod,
		)

	if errors.Is(err, sql.ErrNoRows) {
		return res, components.ErrNoAlarm
	} else if err != nil {
		return res, fmt.Errorf("error executing query: %w", err)
	}

	res.DueTime = time.UnixMilli(dueTime)
	if interval != nil {
		res.Interval = *interval
	}
	if cron != nil {
		res.Cron = *cron
	}
	res.Kind = components.AlarmKind(kind)
	if jobMethod != nil {
		res.JobMethod = *jobMethod
	}
	if ttlTime != nil {
		res.TTL = new(time.UnixMilli(*ttlTime))
	}

	return res, nil
}

func (s *SQLiteProvider) RenewAlarmLeases(ctx context.Context, req components.RenewAlarmLeasesReq) (res components.RenewAlarmLeasesRes, err error) {
	// Renewal is always scoped to a set of hosts
	// With no host there's nothing to renew, so we e must return early here, as otherwise the query would contain an invalid "host_id IN ()" clause
	if len(req.Hosts) == 0 {
		return res, nil
	}

	now := s.clock.Now()
	expTime := now.Add(s.cfg.AlarmsLeaseDuration).UnixMilli()
	healthCutoff := now.Add(-1 * s.cfg.HostHealthCheckDeadline).UnixMilli()

	var leaseIdCondition string

	args := make([]any, 3+len(req.Leases)+len(req.Hosts))
	args[0] = expTime
	args[1] = now.UnixMilli()

	// If we have a list of leases, we restrict by them too
	if len(req.Leases) > 0 {
		// Add lease conditions
		b := strings.Builder{}
		b.Grow(len(req.Leases)*2 + len(" AND alarm_lease_id IN ()"))
		b.WriteString(" AND alarm_lease_id IN (")
		for i, lease := range req.Leases {
			if i == 0 {
				b.WriteRune('?')
			} else {
				b.WriteString(",?")
			}
			args[2+i] = lease.LeaseID()
		}
		b.WriteRune(')')

		leaseIdCondition = b.String()
	}

	// Add host and health-cutoff conditions
	hostPlaceholders := getInPlaceholders(req.Hosts, args, 2+len(req.Leases))
	args[2+len(req.Leases)+len(req.Hosts)] = healthCutoff

	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// Disable the "G202: SQL string concatenation" gosec warning, since there's no risk of SQL injection here
	// #nosec G202
	rows, err := s.db.QueryContext(queryCtx,
		`
		UPDATE `+s.tablePrefix+`alarms
		SET alarm_lease_expiration_time = ?
		WHERE
			alarm_lease_expiration_time IS NOT NULL
			AND alarm_lease_expiration_time >= ?
			`+leaseIdCondition+`
			AND alarm_id IN (
				SELECT a.alarm_id FROM `+s.tablePrefix+`alarms a
				JOIN `+s.tablePrefix+`active_actors aa ON a.actor_type = aa.actor_type AND a.actor_id = aa.actor_id
				JOIN `+s.tablePrefix+`hosts h ON aa.host_id = h.host_id
				WHERE
					aa.host_id IN (`+hostPlaceholders+`)
					AND h.host_last_health_check >= ?
			)
		RETURNING actor_type, actor_id, alarm_name, alarm_id, alarm_lease_id, alarm_due_time`,
		args...)
	if err != nil {
		return res, fmt.Errorf("query error: %w", err)
	}
	defer rows.Close()

	var renewedLeases []*ref.AlarmLease
	for rows.Next() {
		var (
			aRef             ref.AlarmRef
			alarmID, leaseID string
			dueTime          int64
		)
		err = rows.Scan(&aRef.ActorType, &aRef.ActorID, &aRef.Name, &alarmID, &leaseID, &dueTime)
		if err != nil {
			return res, fmt.Errorf("error scanning rows: %w", err)
		}

		renewedLeases = append(renewedLeases, ref.NewAlarmLease(
			aRef,
			alarmID,
			time.UnixMilli(dueTime),
			leaseID,
		))
	}

	err = rows.Err()
	if err != nil {
		return res, fmt.Errorf("error scanning rows: %w", err)
	}

	res.Leases = renewedLeases
	return res, nil
}

func (s *SQLiteProvider) ReleaseAlarmLease(ctx context.Context, lease *ref.AlarmLease) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	res, err := s.db.ExecContext(queryCtx, `
		UPDATE `+s.tablePrefix+`alarms
		SET
			alarm_lease_id = NULL,
			alarm_lease_expiration_time = NULL
		WHERE
			alarm_id = ?
			AND alarm_lease_id = ?
			AND alarm_lease_expiration_time IS NOT NULL
			AND alarm_lease_expiration_time >= ?`,
		lease.Key(), lease.LeaseID(), s.clock.Now().UnixMilli(),
	)
	if err != nil {
		return fmt.Errorf("error executing query: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("error counting affected rows: %w", err)
	}
	if affected == 0 {
		return components.ErrNoAlarm
	}

	return nil
}

func (s *SQLiteProvider) UpdateLeasedAlarm(ctx context.Context, lease *ref.AlarmLease, req components.UpdateLeasedAlarmReq) (err error) {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	whereClause := `WHERE
		alarm_id = ?
		AND alarm_lease_id = ?
		AND alarm_lease_expiration_time IS NOT NULL
		AND alarm_lease_expiration_time >= ?`

	now := s.clock.Now()

	// If we want to refresh the lease...
	var res sql.Result
	if req.RefreshLease {
		// Disable the "G202: SQL string concatenation" gosec warning, since there's no risk of SQL injection here
		// #nosec G202
		res, err = s.db.ExecContext(queryCtx, `
			UPDATE `+s.tablePrefix+`alarms
			SET
				alarm_lease_expiration_time = ?,
				alarm_due_time = ?
			`+whereClause,
			now.Add(s.cfg.AlarmsLeaseDuration).UnixMilli(), req.DueTime.UnixMilli(),
			lease.Key(), lease.LeaseID(), now.UnixMilli(),
		)
	} else {
		// Disable the "G202: SQL string concatenation" gosec warning, since there's no risk of SQL injection here
		// #nosec G202
		res, err = s.db.ExecContext(queryCtx, `
			UPDATE `+s.tablePrefix+`alarms
			SET
				alarm_lease_id = NULL,
				alarm_lease_expiration_time = NULL,
				alarm_due_time = ?
			`+whereClause,
			req.DueTime.UnixMilli(),
			lease.Key(), lease.LeaseID(), now.UnixMilli(),
		)
	}
	if err != nil {
		return fmt.Errorf("error executing query: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("error counting affected rows: %w", err)
	}
	if affected == 0 {
		return components.ErrNoAlarm
	}

	return nil
}

func (s *SQLiteProvider) DeleteLeasedAlarm(ctx context.Context, lease *ref.AlarmLease) error {
	queryCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// Note on the query:
	// Deactivating an actor clears alarm_lease_expiration_time to NULL while keeping alarm_lease_id intact
	// Requiring alarm_lease_id = ? lets that interrupted execution finalize its own occurrence while preventing any stale expired lease holder from matching an unleased row after ReleaseAlarmLease
	// #nosec G202 -- the only concatenated value is the static table prefix, not user input
	res, err := s.db.ExecContext(queryCtx, `
		DELETE FROM `+s.tablePrefix+`alarms
		WHERE
			alarm_id = ?
			AND alarm_lease_id = ?
			AND (
				(
					alarm_lease_expiration_time IS NOT NULL
					AND alarm_lease_expiration_time >= ?
				)
				OR (alarm_lease_expiration_time IS NULL AND alarm_due_time = ?)
			)`,
		lease.Key(), lease.LeaseID(), s.clock.Now().UnixMilli(), lease.DueTime().UnixMilli(),
	)
	if err != nil {
		return fmt.Errorf("error executing query: %w", err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("error counting affected rows: %w", err)
	}
	if affected == 0 {
		return components.ErrNoAlarm
	}

	return nil
}

type upcomingAlarmFetcher struct {
	tx      *sql.Tx
	now     time.Time
	log     *slog.Logger
	req     *components.FetchAndLeaseUpcomingAlarmsReq
	timeout time.Duration

	nowMs             int64
	horizonMs         int64
	healthCutoffMs    int64
	leaseExpirationMs int64
	batchSize         int

	// tablePrefix is prepended to table names in the inline queries
	// The fetch queries below are already prefixed
	tablePrefix               string
	fetchNoConstraintsQuery   string
	fetchWithConstraintsQuery string
}

func newUpcomingAlarmFetcher(tx *sql.Tx, s *SQLiteProvider, req *components.FetchAndLeaseUpcomingAlarmsReq) *upcomingAlarmFetcher {
	now := s.clock.Now()

	return &upcomingAlarmFetcher{
		tx:      tx,
		now:     now,
		log:     s.log,
		req:     req,
		timeout: s.timeout,

		nowMs:             now.UnixMilli(),
		horizonMs:         now.Add(s.cfg.AlarmsFetchAheadInterval).UnixMilli(),
		healthCutoffMs:    now.Add(-s.cfg.HostHealthCheckDeadline).UnixMilli(),
		leaseExpirationMs: now.Add(s.cfg.AlarmsLeaseDuration).UnixMilli(),
		batchSize:         s.cfg.AlarmsFetchAheadBatchSize,

		tablePrefix:               s.tablePrefix,
		fetchNoConstraintsQuery:   s.fetchUpcomingAlarmsNoConstraintsQuery,
		fetchWithConstraintsQuery: s.fetchUpcomingAlarmsWithConstraintsQuery,
	}
}

func (u *upcomingAlarmFetcher) FetchUpcoming(ctx context.Context) ([]*ref.AlarmLease, error) {
	// Start by getting the list of active hosts and whether we have any capacity constraint
	activeHosts, err := u.getActiveHosts(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get active hosts and capacities: %w", err)
	}

	// Check if we have any row: if there was no row returned, it means that among the hosts passed as input, either they were all un-healthy, or none had any supported actor type
	// In this case, we can just return
	if activeHosts.Len() == 0 {
		return nil, nil
	}

	// Fetch the upcoming alarms
	fetchedUpcoming, err := u.fetchUpcoming(ctx, activeHosts)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch upcoming alarms: %w", err)
	}

	// If there's no upcoming alarm, nothing to do - just return
	if len(fetchedUpcoming) == 0 {
		return nil, nil
	}

	// Now that we have alarms to execute, we also need to allocate actors for those that don't already have one
	err = u.allocateActors(ctx, activeHosts, fetchedUpcoming)
	if err != nil {
		return nil, fmt.Errorf("failed to allocate actors for alarms: %w", err)
	}

	// Finally, acquire the leases on the alarms
	res, err := u.obtainLeases(ctx, fetchedUpcoming)
	if err != nil {
		return nil, fmt.Errorf("failed to obtain leases on alarms: %w", err)
	}

	return res, nil
}

func (u *upcomingAlarmFetcher) getActiveHosts(ctx context.Context) (activeHosts *activeHostsList, err error) {
	// To start, we create a temporary table in which we store the available capacities for each host and actor type
	// This serves us multiple functions, including also having a pre-loaded list of active hosts that we can reference in queries later
	args := make([]any, len(u.req.Hosts)+1)
	args[0] = u.healthCutoffMs
	hostPlaceholders := getInPlaceholders(u.req.Hosts, args, 1)

	queryCtx, cancel := context.WithTimeout(ctx, u.timeout)
	defer cancel()
	// Disable the "G202: SQL string concatenation" gosec warning, since there's no risk of SQL injection here
	// #nosec G202
	rows, err := u.tx.
		QueryContext(queryCtx,
			// Create the temporary table and insert data in there
			// go-sql-utils sets the PRAGMA "temp_store=MEMORY" by default so this table should stay in-memory
			// (Note the table may already exist if it was created previously in a connection, so that's why we delete all data from it to start)
			// We add the list of hosts passed as input, filtering unhealthy ones out and including available capacity for all
			// Note that if an actor host has no limit on a given actor type, we consider it to be "limited to MaxInt32" (2147483647)
			// Also note that we do not filter out hosts/actor_type combinations at capacity, because we can still fetch alarms for actors active on them
			`
				CREATE TEMPORARY TABLE IF NOT EXISTS temp_capacities (
					host_id text NOT NULL,
					actor_type text NOT NULL,
					idle_timeout integer NOT NULL,
					concurrency_limit integer NOT NULL,
					capacity integer NOT NULL,

					PRIMARY KEY (host_id, actor_type)
				) WITHOUT ROWID, STRICT;

				CREATE INDEX IF NOT EXISTS temp_capacities_actor_type_idx ON temp_capacities (actor_type);

				DELETE FROM temp_capacities;

				INSERT INTO temp_capacities (host_id, actor_type, idle_timeout, concurrency_limit, capacity)
				SELECT
					hat.host_id,
					hat.actor_type,
					hat.actor_idle_timeout,
					COALESCE(hat.actor_concurrency_limit, 0),
					CASE
						WHEN hosts.host_draining != 0 THEN 0
						WHEN hat.actor_concurrency_limit = 0 THEN 2147483647 - COALESCE(haac.active_count, 0)
						ELSE MAX(0, hat.actor_concurrency_limit - COALESCE(haac.active_count, 0))
					END
				FROM `+u.tablePrefix+`host_actor_types AS hat
				JOIN `+u.tablePrefix+`hosts AS hosts ON hat.host_id = hosts.host_id
				LEFT JOIN `+u.tablePrefix+`host_active_actor_count AS haac ON hat.host_id = haac.host_id AND hat.actor_type = haac.actor_type
				WHERE
					hosts.host_last_health_check >= ?
					AND hosts.host_id IN (`+hostPlaceholders+`)
				RETURNING host_id, actor_type, idle_timeout, concurrency_limit, capacity
			`,
			args...,
		)
	if err != nil {
		return nil, fmt.Errorf("error executing query: %w", err)
	}

	defer rows.Close()

	// Read from the query the list of active actor hosts (filtered down from the input list) and whether there's any capacity limit
	activeHosts = newActiveHostsList(len(u.req.Hosts))
	err = activeHosts.ScanRows(rows)
	if err != nil {
		return nil, fmt.Errorf("error scanning rows: %w", err)
	}

	// Return the list of active hosts and whether there's a capacity limit
	return activeHosts, nil
}

func (u *upcomingAlarmFetcher) fetchUpcoming(ctx context.Context, activeHosts *activeHostsList) (fetchedUpcomingAlarmsList, error) {
	// If none of the hosts has a capacity constraint, we can use a simpler/faster path
	var (
		query string
		args  []any
	)
	if activeHosts.hasCapLimit {
		query = u.fetchWithConstraintsQuery
		args = []any{u.healthCutoffMs, u.batchSize, u.horizonMs, u.nowMs, u.batchSize}
	} else {
		query = u.fetchNoConstraintsQuery
		args = []any{u.healthCutoffMs, u.horizonMs, u.nowMs, u.batchSize}
	}

	queryCtx, cancel := context.WithTimeout(ctx, u.timeout)
	defer cancel()
	rows, err := u.tx.QueryContext(queryCtx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("error executing query: %w", err)
	}

	defer rows.Close()

	res := make(fetchedUpcomingAlarmsList, 0, u.batchSize)
	for rows.Next() {
		var r fetchedUpcomingAlarm
		err = rows.Scan(&r.AlarmID, &r.ActorType, &r.ActorID, &r.AlarmDueTime, &r.HostID)
		if err != nil {
			return nil, fmt.Errorf("error scanning rows: %w", err)
		}

		// If host ID not null, there's an active actor
		// It may be active on a un-healthy host, however, so we need to nullify those values to have a new actor created
		if r.HostID != nil && !activeHosts.HasHost(*r.HostID) {
			r.HostID = nil
		}

		res = append(res, r)
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("error scanning rows: %w", rows.Err())
	}

	return res, nil
}

// Allocate actors for fetches alarms that don't have an actor associated with already
// This modifies the fetchedUpcoming parameter
func (u *upcomingAlarmFetcher) allocateActors(ctx context.Context, activeHosts *activeHostsList, fetchedUpcoming fetchedUpcomingAlarmsList) (err error) {
	var stmt *sql.Stmt
	allocatedByActor := make(map[ref.ActorRef]string)
	for i, alarm := range fetchedUpcoming {
		if alarm.HostID != nil {
			// Actor is already allocated
			continue
		}

		actorKey := ref.NewActorRef(alarm.ActorType, alarm.ActorID)
		allocatedHostID, alreadyAllocated := allocatedByActor[actorKey]
		if alreadyAllocated {
			fetchedUpcoming[i].HostID = &allocatedHostID
			continue
		}

		// Lazily prepare the statement if not already
		if stmt == nil {
			clearCtx, clearCancel := context.WithTimeout(ctx, u.timeout)
			// #nosec G202 -- the only concatenated value is the static table prefix, not user input
			_, err = u.tx.ExecContext(clearCtx,
				`UPDATE `+u.tablePrefix+`alarms
				SET alarm_lease_id = NULL, alarm_lease_expiration_time = NULL
				WHERE alarm_lease_expiration_time IS NOT NULL AND alarm_lease_expiration_time < ?`,
				u.nowMs,
			)
			clearCancel()
			if err != nil {
				return fmt.Errorf("error clearing expired alarm leases: %w", err)
			}

			queryCtx, cancel := context.WithTimeout(ctx, u.timeout)
			defer cancel()
			// Note that we perform an upsert query here. This is because the actor (with same type and ID) may already be present in the table, where it's active on a host that has failed (but hasn't been garbage-collected yet)
			// #nosec G202 -- the only concatenated value is the static table prefix, not user input
			stmt, err = u.tx.PrepareContext(queryCtx,
				`REPLACE INTO `+u.tablePrefix+`active_actors (actor_type, actor_id, host_id, actor_idle_timeout, actor_activation)
				VALUES (?, ?, ?, ?, ?)`,
			)
			if err != nil {
				return fmt.Errorf("error preparing statement: %w", err)
			}
			defer stmt.Close()
		}

		// Pick a random host with capacity
		host := activeHosts.HostForActorType(alarm.ActorType)
		if host == nil {
			// This should never happen at this point...
			u.log.Warn("Could not find a host for actor type while trying to allocate the actor for alarm", slog.String("alarmID", alarm.AlarmID), slog.String("actorType", alarm.ActorType))
			continue
		}

		// We set the alarm's due time as actor activation time, or the current time if that's later
		activationTime := max(u.nowMs, alarm.AlarmDueTime)

		// Execute the query
		queryCtx, cancel := context.WithTimeout(ctx, u.timeout)
		_, err = stmt.ExecContext(queryCtx, alarm.ActorType, alarm.ActorID, host.HostID, host.IdleTimeoutMs, activationTime)
		cancel()
		if err != nil {
			return fmt.Errorf("error inserting actor row: %w", err)
		}

		// Update the alarm in-memory and remember the placement for any additional alarms of the same actor in this batch
		allocatedByActor[actorKey] = host.HostID
		fetchedUpcoming[i].HostID = &host.HostID
	}

	return nil
}

func (u *upcomingAlarmFetcher) obtainLeases(ctx context.Context, fetchedUpcoming fetchedUpcomingAlarmsList) ([]*ref.AlarmLease, error) {
	// Because SQLite doesn't support updating multiple rows with different values, we use a deterministic lease ID
	// This allows us to perform a single query to update all rows efficiently
	leaseID := uuid.NewV7().String()

	// Build all arguments
	alarmIDs := make([]string, len(fetchedUpcoming))
	var i int
	for _, a := range fetchedUpcoming {
		if a.HostID == nil {
			// This should never happen at this point...
			u.log.Warn("Wanted to obtain a lease for the alarm, but no host was selected", slog.String("alarmID", a.AlarmID))
			continue
		}

		alarmIDs[i] = a.AlarmID
		i++
	}
	alarmIDs = alarmIDs[:i]

	if i == 0 {
		// Nothing to do, return early
		return nil, nil
	}

	// Build the arguments
	args := make([]any, i+3)
	args[0] = leaseID
	args[1] = u.leaseExpirationMs
	args[2] = u.nowMs
	placeholders := getInPlaceholders(alarmIDs, args, 3)

	// Update all alarms with the matching alarm IDs
	// We add a check to make sure no one else has acquired a (different) lease meanwhile
	queryCtx, cancel := context.WithTimeout(ctx, u.timeout)
	defer cancel()
	// Disable the "G202: SQL string concatenation" gosec warning, since there's no risk of SQL injection here
	// #nosec G202
	rows, err := u.tx.QueryContext(queryCtx,
		`
		UPDATE `+u.tablePrefix+`alarms
		SET
			alarm_lease_id = ? || '_' || alarm_id,
			alarm_lease_expiration_time = ?
		WHERE
			(
				alarm_lease_id IS NULL
				OR alarm_lease_expiration_time IS NULL
				OR alarm_lease_expiration_time < ?
			)
			AND alarm_id IN (`+placeholders+`)
		RETURNING actor_type, actor_id, alarm_name, alarm_id, alarm_lease_id, alarm_due_time
		`,
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("error updating alarms: %w", err)
	}
	defer rows.Close()

	// Read the results
	// Because of the potential of race conditions, someone else may have acquired a lease for the same alarms concurrently, so some rows may not have been updated
	res := make([]*ref.AlarmLease, 0, len(fetchedUpcoming))
	for rows.Next() {
		var (
			aRef               ref.AlarmRef
			rAlarmID, rLeaseID string
			rDueTime           int64
		)
		err = rows.Scan(&aRef.ActorType, &aRef.ActorID, &aRef.Name, &rAlarmID, &rLeaseID, &rDueTime)
		if err != nil {
			return nil, fmt.Errorf("error scanning rows: %w", err)
		}
		res = append(res, ref.NewAlarmLease(
			aRef,
			rAlarmID,
			time.UnixMilli(rDueTime),
			rLeaseID,
		))
	}
	err = rows.Err()
	if err != nil {
		return nil, fmt.Errorf("error scanning rows: %w", err)
	}

	if len(res) != i {
		u.log.Warn("Could not obtain all leases", slog.Int("wanted", i), slog.Int("got", len(res)))
	}

	return res, nil
}

type activeHost struct {
	HostID           string
	ActorType        string
	IdleTimeoutMs    int64
	ConcurrencyLimit int32
	Capacity         int32
}

// String implements fmt.Stringer and it's used for debugging
func (ah activeHost) String() string {
	return fmt.Sprintf(
		"activeHost:[HostID=%q ActorType=%q IdleTimeoutMs=%d ConcurrencyLimit=%d Capacity=%d]",
		ah.HostID, ah.ActorType, ah.IdleTimeoutMs, ah.ConcurrencyLimit, ah.Capacity,
	)
}

type activeHostsList struct {
	hosts       map[string]*activeHost   // Host ID -> active host
	capacities  map[string][]*activeHost // Actor Type -> []active host
	list        []*activeHost
	hasCapLimit bool
}

func newActiveHostsList(hostLen int) *activeHostsList {
	return &activeHostsList{
		hosts:      make(map[string]*activeHost, hostLen),
		list:       make([]*activeHost, 0, hostLen),
		capacities: map[string][]*activeHost{},
	}
}

// HasHost returns true if the list contains the host with the given ID
func (ahl *activeHostsList) HasHost(hostID string) bool {
	_, ok := ahl.hosts[hostID]
	return ok
}

// HostForActorType picks a random host which has capacity to execute the actor type
// After picking a host, it decrements the available capacity on that host
func (ahl *activeHostsList) HostForActorType(actorType string) (host *activeHost) {
	for len(ahl.capacities[actorType]) > 0 {
		// Select a random index
		// Disable the "G404: Use of weak random number generator " gosec warning, since this is not used for anything security-related
		// #nosec G404
		idx := rand.IntN(len(ahl.capacities[actorType]))

		candidate := ahl.capacities[actorType][idx]
		if candidate.Capacity > 0 {
			host = candidate
		}

		candidate.Capacity--
		if candidate.Capacity <= 0 {
			// Delete if capacity is now depleted
			var j int
			for _, t := range ahl.capacities[actorType] {
				if t.HostID == candidate.HostID {
					continue
				}
				ahl.capacities[actorType][j] = t
				j++
			}
			ahl.capacities[actorType] = ahl.capacities[actorType][:j]
		}

		if host != nil {
			return host
		}
	}

	// No host found
	return nil
}

func (ahl *activeHostsList) Len() int {
	return len(ahl.list)
}

func (ahl *activeHostsList) Get(hostID string) *activeHost {
	if hostID == "" {
		return nil
	}
	return ahl.hosts[hostID]
}

func (ahl *activeHostsList) ScanRows(rows *sql.Rows) error {
	for rows.Next() {
		r := &activeHost{}
		err := rows.Scan(&r.HostID, &r.ActorType, &r.IdleTimeoutMs, &r.ConcurrencyLimit, &r.Capacity)
		if err != nil {
			return err
		}

		ahl.hosts[r.HostID] = r
		ahl.list = append(ahl.list, r)

		if r.ConcurrencyLimit > 0 {
			ahl.hasCapLimit = true
		}

		if r.Capacity > 0 {
			if ahl.capacities[r.ActorType] == nil {
				ahl.capacities[r.ActorType] = make([]*activeHost, 0, cap(ahl.list))
			}

			ahl.capacities[r.ActorType] = append(ahl.capacities[r.ActorType], r)
		}
	}

	return rows.Err()
}

// String implements fmt.Stringer and it's used for debugging
func (ahl *activeHostsList) String() string {
	var i int
	hosts := make([]string, len(ahl.hosts))
	for h := range ahl.hosts {
		hosts[i] = h
		i++
	}

	list := make([]string, len(ahl.list))
	for i, v := range ahl.list {
		list[i] = v.String()
	}

	listStr := "[]"
	if len(list) > 0 {
		listStr = "[\n    " + strings.Join(list, "\n    ") + "\n  ]"
	}

	return fmt.Sprintf("activeHostsList:[\n  hosts=[%s]\n  hasCapLimit=%v\n  list=%s\n]", strings.Join(hosts, ","), ahl.hasCapLimit, listStr)
}

type fetchedUpcomingAlarm struct {
	AlarmID      string
	ActorType    string
	ActorID      string
	AlarmDueTime int64
	HostID       *string
}

// String implements fmt.Stringer and it's used for debugging
func (fua fetchedUpcomingAlarm) String() string {
	const RFC3339MilliNoTZ = "2006-01-02T15:04:05.999"

	due := time.UnixMilli(fua.AlarmDueTime).Format(RFC3339MilliNoTZ)

	if fua.HostID != nil {
		return fmt.Sprintf(
			"fetchedUpcomingAlarm:[ID=%q ActorType=%q ActorID=%q DueTime=%q DueTimeUnix=%d HostID=%q]",
			fua.AlarmID, fua.ActorType, fua.ActorID, due, fua.AlarmDueTime, *fua.HostID,
		)
	}

	return fmt.Sprintf(
		"fetchedUpcomingAlarm:[ID=%q ActorType=%q ActorID=%q DueTime=%q DueTimeUnix=%d HostID=nil]",
		fua.AlarmID, fua.ActorType, fua.ActorID, due, fua.AlarmDueTime,
	)
}

type fetchedUpcomingAlarmsList []fetchedUpcomingAlarm

// String implements fmt.Stringer and it's used for debugging
func (ful fetchedUpcomingAlarmsList) String() string {
	listStr := "[]"
	if len(ful) > 0 {
		list := make([]string, len(ful))
		for i, v := range ful {
			list[i] = v.String()
		}
		listStr = "[\n  " + strings.Join(list, "\n  ") + "\n]"
	}

	return "fetchedUpcomingAlarmList:" + listStr
}
