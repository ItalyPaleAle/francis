-- Minimum feature level across live hosts and runtimes, and whether a legacy member deletion or failed recompute still needs a floor check
ALTER TABLE %scluster_config ADD COLUMN feature_floor integer NOT NULL DEFAULT 0 CHECK (feature_floor >= 0);
ALTER TABLE %scluster_config ADD COLUMN feature_floor_dirty boolean NOT NULL DEFAULT false;

-- Feature level reported by each host and runtime
-- Left nullable without a default so writes from older releases (which omit the column) can be detected by triggers and counted as the baseline level 0
ALTER TABLE %shosts ADD COLUMN host_feature_level integer CHECK (host_feature_level >= 0);
ALTER TABLE %sruntimes ADD COLUMN runtime_feature_level integer CHECK (runtime_feature_level >= 0);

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

-- Recomputes and returns the cluster feature floor
-- Crashed members whose leases expire without unregistering keep holding the stored floor until another member joins, leaves, or changes its level
-- Must remain VOLATILE
CREATE OR REPLACE FUNCTION %sraise_feature_floor_v1(
    p_host_health_check_deadline interval
)
RETURNS integer AS $$
DECLARE
    v_floor integer;
    v_dirty boolean;
    v_min integer;
BEGIN
    -- Fast path without locking when the floor cannot increase and it's not in a dirty state
    SELECT feature_floor, feature_floor_dirty INTO v_floor, v_dirty
    FROM %scluster_config
    WHERE cluster_config_id = 1;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    IF NOT v_dirty THEN
        v_min := %sfeature_level_min_v1(p_host_health_check_deadline);
        IF v_min IS NULL OR v_min <= v_floor THEN
            RETURN v_floor;
        END IF;
    END IF;

    -- Lock the cluster_config row to serialize with concurrent registrations and legacy deletes, then re-check with a fresh snapshot
    SELECT feature_floor, feature_floor_dirty INTO v_floor, v_dirty
    FROM %scluster_config
    WHERE cluster_config_id = 1
    FOR UPDATE;

    v_min := %sfeature_level_min_v1(p_host_health_check_deadline);
    IF v_min IS NOT NULL AND v_min > v_floor THEN
        UPDATE %scluster_config
        SET feature_floor = v_min, feature_floor_dirty = false
        WHERE cluster_config_id = 1;
        v_floor := v_min;
    ELSIF v_dirty THEN
        UPDATE %scluster_config
        SET feature_floor_dirty = false
        WHERE cluster_config_id = 1;
    END IF;

    RETURN v_floor;
END;
$$ LANGUAGE plpgsql;

-- Recomputes the cluster feature floor inside a registration transaction (after inserting the member row) and rejects the registration if p_level is below the floor
CREATE OR REPLACE FUNCTION %scheck_feature_level_v1(
    p_level integer,
    p_host_health_check_deadline interval
)
RETURNS integer AS $$
DECLARE
    v_floor integer;
BEGIN
    v_floor := %sraise_feature_floor_v1(p_host_health_check_deadline);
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
