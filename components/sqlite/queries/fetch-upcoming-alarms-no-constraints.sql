-- Fetches the upcoming alarms without constraints on capacity
--
-- Parameters:
-- 1. Host health check cutoff, as UNIX timestamp with ms (int)
-- 2. Lookahead time horizon, as UNIX timestamp with ms (int)
-- 3. Current timestamp, as UNIX timestamp with ms (int)
-- 4. Batch size (int)

WITH
    unhealthy_hosts AS (
        SELECT host_id
        FROM %shosts
        WHERE host_last_health_check < ?
    )
SELECT a.alarm_id, a.actor_type, a.actor_id, a.alarm_due_time, aa.host_id
FROM %salarms AS a
LEFT JOIN %sactive_actors AS aa
    USING (actor_type, actor_id)
WHERE
    a.alarm_due_time <= ?
    AND (
        a.alarm_lease_id IS NULL
        OR a.alarm_lease_expiration_time IS NULL
        OR a.alarm_lease_expiration_time < ?
    )
    AND (
        (
            aa.host_id IS NOT NULL
            AND EXISTS (
                SELECT 1
                FROM temp_capacities AS cap
                WHERE cap.host_id = aa.host_id
                  AND cap.actor_type = a.actor_type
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
                FROM temp_capacities AS cap
                WHERE cap.actor_type = a.actor_type
                  AND cap.capacity > 0
            )
        )
    )
ORDER BY a.alarm_due_time ASC, a.alarm_id
LIMIT ?
