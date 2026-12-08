-- Minimum feature level across live hosts and runtimes, and whether a legacy member deletion or failed recompute still needs a floor check
ALTER TABLE %scluster_config ADD COLUMN feature_floor integer NOT NULL DEFAULT 0 CHECK (feature_floor >= 0);
ALTER TABLE %scluster_config ADD COLUMN feature_floor_dirty boolean NOT NULL DEFAULT false;

-- Tracks whether any level 0 member has joined the cluster, and any pending floor raise waiting to settle
ALTER TABLE %scluster_config ADD COLUMN feature_floor_legacy boolean NOT NULL DEFAULT false;
ALTER TABLE %scluster_config ADD COLUMN feature_floor_pending integer NOT NULL DEFAULT 0 CHECK (feature_floor_pending >= 0);
ALTER TABLE %scluster_config ADD COLUMN feature_floor_pending_since timestamp;

-- Feature level reported by each host and runtime
-- Left nullable without a default so writes from older releases (which omit the column) can be detected by triggers and counted as the baseline level 0
ALTER TABLE %shosts ADD COLUMN host_feature_level integer CHECK (host_feature_level >= 0);
ALTER TABLE %sruntimes ADD COLUMN runtime_feature_level integer CHECK (runtime_feature_level >= 0);

-- Existing clusters upgraded from an earlier release already had level 0 members
UPDATE %scluster_config
SET feature_floor_legacy = true
WHERE cluster_config_id = 1
    AND (EXISTS (SELECT 1 FROM %shosts) OR EXISTS (SELECT 1 FROM %sruntimes));

-- Returns the minimum feature level across live hosts and runtimes, or null if none are live
CREATE OR REPLACE FUNCTION %sfeature_level_min_v1(
    p_host_health_check_deadline interval
)
RETURNS integer AS $$
    SELECT min(lvl) FROM (
        SELECT coalesce(h.host_feature_level, 0) AS lvl
        FROM %shosts AS h
        WHERE h.host_last_health_check >= ((now() AT TIME ZONE 'utc') - p_host_health_check_deadline)
        UNION ALL
        SELECT coalesce(r.runtime_feature_level, 0) AS lvl
        FROM %sruntimes AS r
        WHERE r.runtime_expires_at >= (extract(epoch from (now() at time zone 'utc')) * 1000)::bigint
    ) AS levels;
$$ LANGUAGE sql;

-- Computes the next feature floor state from the minimum live member level p_min (null if none are live)
-- Mirrors FloorState.Next in internal/featurelevel
CREATE OR REPLACE FUNCTION %sfeature_floor_next_v1(
    p_floor integer,
    p_legacy boolean,
    p_pending integer,
    p_pending_since timestamp,
    p_min integer,
    p_now timestamp,
    p_settle interval,
    OUT next_floor integer,
    OUT next_pending integer,
    OUT next_pending_since timestamp
) AS $$
BEGIN
    next_floor := p_floor;
    next_pending := p_pending;
    next_pending_since := p_pending_since;

    -- Clear stale pending state if the floor already caught up
    IF next_pending <= next_floor THEN
        next_pending := 0;
        next_pending_since := NULL;
    END IF;

    -- Cancel any pending raise when no members are live or the minimum is at or below the floor
    IF p_min IS NULL OR p_min <= next_floor THEN
        next_pending := 0;
        next_pending_since := NULL;
        RETURN;
    END IF;

    -- Clusters without level 0 history advance immediately
    IF NOT p_legacy THEN
        next_floor := p_min;
        next_pending := 0;
        next_pending_since := NULL;
        RETURN;
    END IF;

    -- Start a pending raise, or cap an existing one at the lower minimum
    IF next_pending = 0 THEN
        next_pending := p_min;
        next_pending_since := p_now;
    ELSIF p_min < next_pending THEN
        next_pending := p_min;
    END IF;

    -- Commit the pending raise once settled, and start a new settle window if p_min is higher
    IF next_pending_since <= p_now - p_settle THEN
        next_floor := next_pending;
        next_pending := 0;
        next_pending_since := NULL;
        IF p_min > next_floor THEN
            next_pending := p_min;
            next_pending_since := p_now;
        END IF;
    END IF;
END;
$$ LANGUAGE plpgsql;

-- Recomputes and returns the cluster feature floor
-- Crashed members whose leases expire without unregistering keep holding the stored floor until another member joins, leaves, or changes its level
-- Must remain VOLATILE
CREATE OR REPLACE FUNCTION %sraise_feature_floor_v1(
    p_host_health_check_deadline interval,
    p_settle interval
)
RETURNS integer AS $$
DECLARE
    v_now timestamp := now() AT TIME ZONE 'utc';
    v_floor integer;
    v_dirty boolean;
    v_legacy boolean;
    v_pending integer;
    v_pending_since timestamp;
    v_next record;
BEGIN
    -- Fast path without locking when not dirty and the state would not change
    SELECT feature_floor, feature_floor_dirty, feature_floor_legacy, feature_floor_pending, feature_floor_pending_since
    INTO v_floor, v_dirty, v_legacy, v_pending, v_pending_since
    FROM %scluster_config
    WHERE cluster_config_id = 1;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    IF NOT v_dirty THEN
        SELECT * INTO v_next
        FROM %sfeature_floor_next_v1(v_floor, v_legacy, v_pending, v_pending_since, %sfeature_level_min_v1(p_host_health_check_deadline), v_now, p_settle);
        IF v_next.next_floor = v_floor AND v_next.next_pending = v_pending AND v_next.next_pending_since IS NOT DISTINCT FROM v_pending_since THEN
            RETURN v_floor;
        END IF;
    END IF;

    -- Lock the cluster_config row to serialize with concurrent registrations and legacy deletes, then re-check with a fresh snapshot
    SELECT feature_floor, feature_floor_dirty, feature_floor_legacy, feature_floor_pending, feature_floor_pending_since
    INTO v_floor, v_dirty, v_legacy, v_pending, v_pending_since
    FROM %scluster_config
    WHERE cluster_config_id = 1
    FOR UPDATE;

    SELECT * INTO v_next
    FROM %sfeature_floor_next_v1(v_floor, v_legacy, v_pending, v_pending_since, %sfeature_level_min_v1(p_host_health_check_deadline), v_now, p_settle);
    IF v_dirty OR v_next.next_floor <> v_floor OR v_next.next_pending <> v_pending OR v_next.next_pending_since IS DISTINCT FROM v_pending_since THEN
        UPDATE %scluster_config
        SET
            feature_floor = v_next.next_floor,
            feature_floor_dirty = false,
            feature_floor_pending = v_next.next_pending,
            feature_floor_pending_since = v_next.next_pending_since
        WHERE cluster_config_id = 1;
    END IF;

    RETURN v_next.next_floor;
END;
$$ LANGUAGE plpgsql;

-- Recomputes the cluster feature floor inside a registration transaction (after inserting the member row) and rejects the registration if p_level is below the floor
CREATE OR REPLACE FUNCTION %scheck_feature_level_v1(
    p_level integer,
    p_host_health_check_deadline interval,
    p_settle interval
)
RETURNS integer AS $$
DECLARE
    v_floor integer;
BEGIN
    v_floor := %sraise_feature_floor_v1(p_host_health_check_deadline, p_settle);
    IF p_level < v_floor THEN
        RAISE EXCEPTION 'FEATURE_LEVEL_BELOW_FLOOR'
            USING
                ERRCODE = 'P0001',
                DETAIL = format('feature level %s is below the cluster feature floor %s', p_level, v_floor);
    END IF;
    RETURN v_floor;
END;
$$ LANGUAGE plpgsql;

-- Rejects writes that omit the feature level (from releases before feature levels were introduced) once the cluster floor is above the baseline level 0
CREATE OR REPLACE FUNCTION %srequire_feature_level_fn()
RETURNS trigger AS $$
DECLARE
    v_floor integer;
BEGIN
    SELECT feature_floor INTO v_floor
    FROM %scluster_config
    WHERE cluster_config_id = 1;

    IF v_floor > 0 THEN
        RAISE EXCEPTION 'FEATURE_LEVEL_BELOW_FLOOR'
            USING
                ERRCODE = 'P0001',
                DETAIL = format('missing feature level while cluster feature floor is %s', v_floor),
                HINT = 'Upgrade Francis to a release that supports feature level ' || v_floor;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER %phosts_require_feature_level
BEFORE INSERT OR UPDATE ON %shosts
FOR EACH ROW
WHEN (NEW.host_feature_level IS NULL)
EXECUTE FUNCTION %srequire_feature_level_fn();

CREATE TRIGGER %pruntimes_require_feature_level
BEFORE INSERT OR UPDATE ON %sruntimes
FOR EACH ROW
WHEN (NEW.runtime_feature_level IS NULL)
EXECUTE FUNCTION %srequire_feature_level_fn();

-- Mark the cluster as having had a level 0 member on the first level 0 write
CREATE OR REPLACE FUNCTION %smark_feature_floor_legacy_fn()
RETURNS trigger AS $$
BEGIN
    UPDATE %scluster_config
    SET feature_floor_legacy = true
    WHERE cluster_config_id = 1 AND NOT feature_floor_legacy;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER %phosts_mark_feature_floor_legacy
AFTER INSERT OR UPDATE OF host_feature_level ON %shosts
FOR EACH ROW
WHEN (coalesce(NEW.host_feature_level, 0) = 0)
EXECUTE FUNCTION %smark_feature_floor_legacy_fn();

CREATE TRIGGER %pruntimes_mark_feature_floor_legacy
AFTER INSERT OR UPDATE OF runtime_feature_level ON %sruntimes
FOR EACH ROW
WHEN (coalesce(NEW.runtime_feature_level, 0) = 0)
EXECUTE FUNCTION %smark_feature_floor_legacy_fn();

-- Marks the cluster feature floor for recomputation when a member from a release before feature levels unregisters cleanly
-- Upgraded binaries call RaiseFeatureFloor themselves after deleting a member, while older binaries only delete their row
CREATE OR REPLACE FUNCTION %smark_feature_floor_dirty_fn()
RETURNS trigger AS $$
BEGIN
    UPDATE %scluster_config
    SET feature_floor_dirty = true
    WHERE cluster_config_id = 1;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER %phosts_legacy_delete_mark_floor_dirty
AFTER DELETE ON %shosts
FOR EACH ROW
WHEN (OLD.host_feature_level IS NULL)
EXECUTE FUNCTION %smark_feature_floor_dirty_fn();

CREATE TRIGGER %pruntimes_legacy_delete_mark_floor_dirty
AFTER DELETE ON %sruntimes
FOR EACH ROW
WHEN (OLD.runtime_feature_level IS NULL)
EXECUTE FUNCTION %smark_feature_floor_dirty_fn();
