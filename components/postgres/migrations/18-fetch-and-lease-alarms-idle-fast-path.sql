-- Let fetch_and_lease_upcoming_alarms_v1 return before it creates its temporary tables when no alarm can be leased
-- Creating and dropping them writes to the system catalogs, so a poll that found nothing still generated write-ahead log and consumed a transaction ID
CREATE OR REPLACE FUNCTION %sfetch_and_lease_upcoming_alarms_v1(
    p_host_ids uuid[],
    p_host_health_check_deadline interval,
    p_alarms_fetch_ahead_interval interval,
    p_alarms_lease_duration interval,
    p_batch_size integer
)
RETURNS TABLE (
    r_alarm_id uuid,
    r_actor_type text,
    r_actor_id text,
    r_alarm_name text,
    -- UTC
    r_alarm_due_time timestamp,
    r_lease_id uuid
) AS $$
DECLARE
    -- All time variables are UTC
    v_now timestamp;
    v_horizon timestamp;
    v_health_cutoff timestamp;
    v_lease_expiration timestamp;
    v_allocated_host_id uuid;
    v_existing_active_host uuid;
    v_actor_lock_key bigint;
    rec RECORD;
BEGIN
    -- Initialize time variables
    v_now := now() AT TIME ZONE 'utc';
    v_horizon := v_now + p_alarms_fetch_ahead_interval;
    v_health_cutoff := v_now - p_host_health_check_deadline;
    v_lease_expiration := v_now + p_alarms_lease_duration;

    -- Return early when no alarm is due and unleased for an actor type that the requested hosts serve
    -- Every later query applies these conditions too, so this never hides an alarm that the rest of the function would lease
    -- The check only reads, which keeps a poll that finds nothing free of catalog writes
    IF NOT EXISTS (
        SELECT 1
        FROM %salarms AS a
        WHERE
            a.alarm_due_time <= v_horizon
            AND (
                a.alarm_lease_id IS NULL
                OR a.alarm_lease_expiration_time IS NULL
                OR a.alarm_lease_expiration_time < v_now
            )
            AND EXISTS (
                SELECT 1
                FROM %shost_actor_types AS hat
                WHERE
                    hat.host_id = ANY(p_host_ids)
                    AND hat.actor_type = a.actor_type
            )
    ) THEN
        RETURN;
    END IF;

    -- Create temporary table for active hosts with their capacities
    CREATE TEMPORARY TABLE temp_active_hosts (
        host_id uuid NOT NULL,
        actor_type text NOT NULL,
        actor_idle_timeout interval NOT NULL,
        concurrency_limit integer NOT NULL,
        available_capacity integer NOT NULL,
        PRIMARY KEY (host_id, actor_type)
    ) ON COMMIT DROP;

    -- Populate the temporary table with active hosts and their available capacities
    -- Draining hosts get available_capacity = 0 so they keep serving already-active actors without receiving cold placements
    WITH
        current_count AS (
            SELECT aa.host_id, aa.actor_type, COUNT(*) AS active_count
            FROM %sactive_actors AS aa
            GROUP BY aa.host_id, aa.actor_type
        )
    INSERT INTO temp_active_hosts
        (host_id, actor_type, actor_idle_timeout, concurrency_limit, available_capacity)
    SELECT
        hat.host_id,
        hat.actor_type,
        hat.actor_idle_timeout,
        COALESCE(hat.actor_concurrency_limit, 0) AS concurrency_limit,
        CASE
            WHEN h.host_draining THEN 0
            WHEN hat.actor_concurrency_limit = 0 THEN 2147483647 - COALESCE(current_count.active_count, 0)
            ELSE GREATEST(0, hat.actor_concurrency_limit - COALESCE(current_count.active_count, 0))
        END AS available_capacity
    FROM %shost_actor_types AS hat
    INNER JOIN %shosts h ON
        hat.host_id = h.host_id
    LEFT JOIN current_count ON
        hat.host_id = current_count.host_id
        AND hat.actor_type = current_count.actor_type
    WHERE
        h.host_last_health_check >= v_health_cutoff
        AND h.host_id = ANY(p_host_ids);

    -- Early return if no active hosts found
    IF NOT EXISTS (SELECT 1 FROM temp_active_hosts) THEN
        RETURN;
    END IF;

    -- Create temporary table for upcoming alarms
    CREATE TEMPORARY TABLE temp_upcoming_alarms (
        alarm_id uuid NOT NULL,
        actor_type text NOT NULL,
        actor_id text NOT NULL,
        alarm_name text NOT NULL,
        alarm_due_time timestamp NOT NULL,
        existing_host_id uuid,
        allocated_host_id uuid
    ) ON COMMIT DROP;

    -- Fetch upcoming alarms based on whether we have capacity constraints
    IF EXISTS (
        SELECT 1 FROM temp_active_hosts
        WHERE concurrency_limit > 0
    ) THEN
        INSERT INTO temp_upcoming_alarms
            (alarm_id, actor_type, actor_id, alarm_name, alarm_due_time, existing_host_id)
        WITH
            allowed_actor_hosts AS (
                SELECT tah.host_id FROM temp_active_hosts AS tah

                UNION

                SELECT aa.host_id
                FROM %sactive_actors AS aa
                INNER JOIN temp_active_hosts AS tah ON
                    aa.actor_type = tah.actor_type
                INNER JOIN %shosts AS h ON
                    aa.host_id = h.host_id
                WHERE
                    h.host_last_health_check < v_health_cutoff
            ),
            actor_type_capacity AS (
                SELECT tah.actor_type, LEAST(SUM(tah.available_capacity), p_batch_size) AS total_capacity
                FROM temp_active_hosts AS tah
                GROUP BY tah.actor_type
            ),
            ranked_alarms AS (
                SELECT
                    a.alarm_id, a.actor_type, a.actor_id,
                    a.alarm_name, a.alarm_due_time,
                    aa.host_id AS existing_host_id,
                    atc.total_capacity,
                    CASE
                        WHEN
                            aa.host_id IS NULL
                            OR NOT EXISTS (
                                SELECT 1 FROM temp_active_hosts
                                WHERE temp_active_hosts.host_id = aa.host_id
                                  AND temp_active_hosts.actor_type = a.actor_type
                            )
                        THEN 0
                        ELSE 1
                    END AS active_actor,
                    SUM(1)
                        FILTER (
                            WHERE aa.host_id IS NULL
                            OR NOT EXISTS (
                                SELECT 1 FROM temp_active_hosts
                                WHERE temp_active_hosts.host_id = aa.host_id
                                  AND temp_active_hosts.actor_type = a.actor_type
                            )
                        )
                        OVER (
                            PARTITION BY a.actor_type
                            ORDER BY a.alarm_due_time, a.alarm_id
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                        ) AS rownum
                FROM %salarms AS a
                INNER JOIN actor_type_capacity AS atc ON
                    a.actor_type = atc.actor_type
                LEFT JOIN %sactive_actors AS aa ON
                    a.actor_type = aa.actor_type
                    AND a.actor_id = aa.actor_id
                WHERE
                    a.alarm_due_time <= v_horizon
                    AND (
                        a.alarm_lease_id IS NULL
                        OR a.alarm_lease_expiration_time IS NULL
                        OR a.alarm_lease_expiration_time < v_now
                    )
                    AND (
                        aa.host_id IS NULL
                        OR EXISTS (
                            SELECT 1
                            FROM allowed_actor_hosts AS ah
                            WHERE ah.host_id = aa.host_id
                        )
                    )
            )
        SELECT
            alarm_id,
            actor_type,
            actor_id,
            alarm_name,
            alarm_due_time,
            existing_host_id
        FROM ranked_alarms
        WHERE
            active_actor = 1
            OR rownum <= total_capacity
        ORDER BY alarm_due_time, alarm_id
        LIMIT p_batch_size;
    ELSE
        INSERT INTO temp_upcoming_alarms
            (alarm_id, actor_type, actor_id, alarm_name, alarm_due_time, existing_host_id)
        WITH
            unhealthy_hosts AS (
                SELECT h.host_id
                FROM %shosts AS h
                WHERE h.host_last_health_check < v_health_cutoff
            )
        SELECT
            a.alarm_id, a.actor_type, a.actor_id,
            a.alarm_name, a.alarm_due_time,
            aa.host_id AS existing_host_id
        FROM %salarms AS a
        LEFT JOIN %sactive_actors AS aa ON
            a.actor_type = aa.actor_type
            AND a.actor_id = aa.actor_id
        WHERE
            a.alarm_due_time <= v_horizon
            AND (
                a.alarm_lease_id IS NULL
                OR a.alarm_lease_expiration_time IS NULL
                OR a.alarm_lease_expiration_time < v_now
            )
            AND (
                (
                    aa.host_id IS NOT NULL
                    AND EXISTS (
                        SELECT 1
                        FROM temp_active_hosts AS tah
                        WHERE tah.host_id = aa.host_id
                          AND tah.actor_type = a.actor_type
                    )
                )
                OR (
                    (
                        aa.host_id IS NULL
                        OR EXISTS (
                            SELECT 1
                            FROM unhealthy_hosts AS uh
                            WHERE uh.host_id = aa.host_id
                        )
                    )
                    AND EXISTS (
                        SELECT 1
                        FROM temp_active_hosts AS tah
                        WHERE tah.actor_type = a.actor_type
                          AND tah.available_capacity > 0
                    )
                )
            )
        ORDER BY a.alarm_due_time, a.alarm_id
        LIMIT p_batch_size;
    END IF;

    -- Filter out alarms with actors on unhealthy hosts
    UPDATE temp_upcoming_alarms
    SET existing_host_id = NULL
    WHERE
        existing_host_id IS NOT NULL
        AND NOT EXISTS (
            SELECT 1 FROM temp_active_hosts AS tah
            WHERE
                tah.host_id = temp_upcoming_alarms.existing_host_id
                AND tah.actor_type = temp_upcoming_alarms.actor_type
        );

    -- Early return if no alarms found
    IF NOT EXISTS(SELECT 1 FROM temp_upcoming_alarms) THEN
        RETURN;
    END IF;

    -- Allocate cold actors once per distinct (actor_type, actor_id)
    FOR rec IN
        SELECT
            tua.actor_type,
            tua.actor_id,
            MIN(tua.alarm_due_time) AS alarm_due_time
        FROM temp_upcoming_alarms AS tua
        WHERE tua.existing_host_id IS NULL
        GROUP BY tua.actor_type, tua.actor_id
        ORDER BY MIN(tua.alarm_due_time), tua.actor_type, tua.actor_id
    LOOP
        v_actor_lock_key := abs(%sh_bigint(rec.actor_type || '::' || rec.actor_id));

        IF pg_try_advisory_xact_lock(v_actor_lock_key) THEN
            IF NOT %sactor_active_v1(rec.actor_type, rec.actor_id, v_health_cutoff) THEN
                SELECT host_id INTO v_allocated_host_id
                FROM temp_active_hosts
                WHERE
                    actor_type = rec.actor_type
                    AND available_capacity > 0
                ORDER BY
                    available_capacity DESC,
                    random()
                LIMIT 1;

                IF v_allocated_host_id IS NOT NULL THEN
                    INSERT INTO %sactive_actors
                        (actor_type, actor_id, host_id, actor_idle_timeout, actor_activation)
                    SELECT
                        rec.actor_type,
                        rec.actor_id,
                        v_allocated_host_id,
                        tah.actor_idle_timeout,
                        GREATEST(rec.alarm_due_time, v_now)
                    FROM temp_active_hosts AS tah
                    WHERE
                        tah.host_id = v_allocated_host_id
                        AND tah.actor_type = rec.actor_type
                    ON CONFLICT (actor_type, actor_id) DO UPDATE SET
                        host_id = EXCLUDED.host_id,
                        actor_idle_timeout = EXCLUDED.actor_idle_timeout,
                        actor_activation = EXCLUDED.actor_activation;

                    UPDATE temp_upcoming_alarms
                    SET allocated_host_id = v_allocated_host_id
                    WHERE
                        actor_type = rec.actor_type
                        AND actor_id = rec.actor_id
                        AND existing_host_id IS NULL;

                    UPDATE temp_active_hosts
                    SET available_capacity = available_capacity - 1
                    WHERE
                        host_id = v_allocated_host_id
                        AND actor_type = rec.actor_type;

                    v_allocated_host_id := NULL;
                END IF;
            ELSE
                SELECT aa.host_id INTO v_existing_active_host
                FROM %sactive_actors AS aa
                INNER JOIN temp_active_hosts AS tah ON
                    tah.host_id = aa.host_id
                    AND tah.actor_type = aa.actor_type
                WHERE
                    aa.actor_type = rec.actor_type
                    AND aa.actor_id = rec.actor_id;

                IF v_existing_active_host IS NOT NULL THEN
                    UPDATE temp_upcoming_alarms
                    SET existing_host_id = v_existing_active_host
                    WHERE
                        actor_type = rec.actor_type
                        AND actor_id = rec.actor_id
                        AND existing_host_id IS NULL;

                    v_existing_active_host := NULL;
                END IF;
            END IF;
        END IF;
    END LOOP;

    -- Finally, acquire leases on all alarms that have actors (existing or allocated)
    RETURN QUERY
    UPDATE %salarms
    SET
        alarm_lease_id = gen_random_uuid(),
        alarm_lease_expiration_time = v_lease_expiration
    FROM temp_upcoming_alarms AS tua
    WHERE
        %salarms.alarm_id = tua.alarm_id
        AND (
            tua.existing_host_id IS NOT NULL
            OR tua.allocated_host_id IS NOT NULL
        )
        AND (
            %salarms.alarm_lease_id IS NULL
            OR %salarms.alarm_lease_expiration_time IS NULL
            OR %salarms.alarm_lease_expiration_time < v_now
        )
    RETURNING
        %salarms.alarm_id AS r_alarm_id,
        %salarms.actor_type AS r_actor_type,
        %salarms.actor_id AS r_actor_id,
        %salarms.alarm_name AS r_alarm_name,
        %salarms.alarm_due_time AS r_alarm_due_time,
        %salarms.alarm_lease_id AS r_lease_id;

END;
$$ LANGUAGE plpgsql;
