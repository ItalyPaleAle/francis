-- The cluster crypto floor: the lowest crypto level among live hosts and runtimes, recorded so that it only ever rises
-- Level 1 presents and trusts Ed25519 only, level 2 also trusts the ML-DSA-87 roots, and level 3 presents ML-DSA-87
ALTER TABLE %scluster_config ADD COLUMN crypto_floor integer NOT NULL DEFAULT 1 CHECK (crypto_floor BETWEEN 1 AND 3);

-- Each member's crypto level
-- The columns are nullable and have no default on purpose: releases without crypto levels leave them empty, which is how the fence triggers below recognize their writes, and how the floor counts them as level 1
ALTER TABLE %shosts ADD COLUMN host_crypto_level integer CHECK (host_crypto_level BETWEEN 1 AND 3);
ALTER TABLE %sruntimes ADD COLUMN runtime_crypto_level integer CHECK (runtime_crypto_level BETWEEN 1 AND 3);

-- Returns the lowest crypto level among live hosts and runtimes, or null when there are none
-- A member without a recorded level counts as level 1
CREATE OR REPLACE FUNCTION %scrypto_level_min_v1(
    p_host_health_check_deadline interval
)
RETURNS integer AS $$
    SELECT min(lvl) FROM (
        SELECT coalesce(h.host_crypto_level, 1) AS lvl
        FROM %shosts AS h
        WHERE h.host_last_health_check >= ((now() AT TIME ZONE 'utc') - p_host_health_check_deadline)
        UNION ALL
        SELECT coalesce(r.runtime_crypto_level, 1) AS lvl
        FROM %sruntimes AS r
        WHERE r.runtime_expires_at >= (extract(epoch from (now() at time zone 'utc')) * 1000)::bigint
    ) AS levels;
$$ LANGUAGE sql;

-- Recomputes the cluster crypto floor and returns it
-- The new floor is the greater of the current floor and the lowest level among live members, so it never decreases, and an empty cluster leaves it unchanged
-- The function must stay VOLATILE (the default): under READ COMMITTED each statement takes a fresh snapshot, so the minimum read after taking the row lock includes members that registered while this waited for it
-- A STABLE function would reuse the snapshot of the calling query, which predates the wait, and could raise the floor above a member that just registered
CREATE OR REPLACE FUNCTION %sraise_crypto_floor_v1(
    p_host_health_check_deadline interval
)
RETURNS integer AS $$
DECLARE
    v_floor integer;
    v_min integer;
BEGIN
    -- Read the floor and the minimum without a lock first, so periodic calls don't contend with registrations when nothing can change
    -- This can only skip a raise, never perform one, so it is safe without the lock
    SELECT crypto_floor INTO v_floor
    FROM %scluster_config
    WHERE cluster_config_id = 1;
    IF NOT FOUND THEN
        RETURN 1;
    END IF;

    v_min := %scrypto_level_min_v1(p_host_health_check_deadline);
    IF v_min IS NULL OR v_min <= v_floor THEN
        RETURN v_floor;
    END IF;

    -- Take the row lock that registrations also take, then read the floor and the minimum again with fresh snapshots
    SELECT crypto_floor INTO v_floor
    FROM %scluster_config
    WHERE cluster_config_id = 1
    FOR UPDATE;

    v_min := %scrypto_level_min_v1(p_host_health_check_deadline);
    IF v_min IS NOT NULL AND v_min > v_floor THEN
        UPDATE %scluster_config
        SET crypto_floor = v_min
        WHERE cluster_config_id = 1;
        v_floor := v_min;
    END IF;

    RETURN v_floor;
END;
$$ LANGUAGE plpgsql;

-- Admits a member at the given crypto level, returning the floor
-- It runs inside a registration transaction after the member's row was written, so the recompute counts the new member and the hosts the registration just deleted for having expired
-- It raises CRYPTO_LEVEL_BELOW_FLOOR when the member's level is below the floor
CREATE OR REPLACE FUNCTION %sadmit_crypto_level_v1(
    p_level integer,
    p_host_health_check_deadline interval
)
RETURNS integer AS $$
DECLARE
    v_floor integer;
BEGIN
    v_floor := %sraise_crypto_floor_v1(p_host_health_check_deadline);
    IF p_level < v_floor THEN
        RAISE EXCEPTION 'CRYPTO_LEVEL_BELOW_FLOOR'
            USING
                ERRCODE = 'P0001',
                DETAIL = format('crypto level %s is below the cluster crypto floor %s', p_level, v_floor);
    END IF;
    RETURN v_floor;
END;
$$ LANGUAGE plpgsql;

-- Rejects writes from releases without crypto levels once the cluster has started switching to ML-DSA-87
-- Those releases don't follow the floor, so letting them register hosts or renew their membership would leave members the rest of the cluster can no longer authenticate
-- Downgrading after the switch is unsupported, and this makes it fail loudly instead of silently
CREATE OR REPLACE FUNCTION %sfence_legacy_crypto_v1()
RETURNS trigger AS $$
DECLARE
    v_floor integer;
BEGIN
    SELECT crypto_floor INTO v_floor
    FROM %scluster_config
    WHERE cluster_config_id = 1;

    IF v_floor >= 2 THEN
        RAISE EXCEPTION 'CRYPTO_LEVEL_BELOW_FLOOR'
            USING
                ERRCODE = 'P0001',
                DETAIL = format('this release of Francis predates crypto levels, and the cluster crypto floor is %s', v_floor),
                HINT = 'Upgrade Francis: this cluster has switched to post-quantum credentials, and downgrading is not supported';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- The triggers run only for rows without a level, which only releases without crypto levels write, so they add nothing to the writes of current releases
-- Postgres fires BEFORE INSERT triggers for INSERT ... ON CONFLICT too, which covers the runtime membership upsert
CREATE TRIGGER %phosts_fence_legacy_crypto
BEFORE INSERT OR UPDATE ON %shosts
FOR EACH ROW
WHEN (NEW.host_crypto_level IS NULL)
EXECUTE FUNCTION %sfence_legacy_crypto_v1();

CREATE TRIGGER %pruntimes_fence_legacy_crypto
BEFORE INSERT OR UPDATE ON %sruntimes
FOR EACH ROW
WHEN (NEW.runtime_crypto_level IS NULL)
EXECUTE FUNCTION %sfence_legacy_crypto_v1();
