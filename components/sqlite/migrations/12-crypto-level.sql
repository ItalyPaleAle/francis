-- The cluster crypto floor: the lowest crypto level among live hosts and runtimes, recorded so that it only ever rises
-- Level 1 presents and trusts Ed25519 only, level 2 also trusts the ML-DSA-87 roots, and level 3 presents ML-DSA-87
ALTER TABLE %scluster_config ADD COLUMN crypto_floor integer NOT NULL DEFAULT 1 CHECK (crypto_floor BETWEEN 1 AND 3);

-- Each member's crypto level
-- The columns are nullable and have no default on purpose: releases without crypto levels leave them empty, which is how the fence triggers below recognize their writes, and how the floor counts them as level 1
ALTER TABLE %shosts ADD COLUMN host_crypto_level integer CHECK (host_crypto_level BETWEEN 1 AND 3);
ALTER TABLE %sruntimes ADD COLUMN runtime_crypto_level integer CHECK (runtime_crypto_level BETWEEN 1 AND 3);

-- Reject writes from releases without crypto levels once the cluster has started switching to ML-DSA-87
-- Those releases don't follow the floor, so letting them register hosts or renew their membership would leave members the rest of the cluster can no longer authenticate
-- The triggers run only for rows without a level, which only releases without crypto levels write
-- SQLite runs BEFORE INSERT triggers for upserts too, which covers the runtime membership upsert
CREATE TRIGGER %shosts_fence_legacy_crypto_insert
BEFORE INSERT ON %shosts
FOR EACH ROW
WHEN NEW.host_crypto_level IS NULL
    AND (SELECT crypto_floor FROM %scluster_config WHERE cluster_config_id = 1) >= 2
BEGIN
    SELECT RAISE(ABORT, 'CRYPTO_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %shosts_fence_legacy_crypto_update
BEFORE UPDATE ON %shosts
FOR EACH ROW
WHEN NEW.host_crypto_level IS NULL
    AND (SELECT crypto_floor FROM %scluster_config WHERE cluster_config_id = 1) >= 2
BEGIN
    SELECT RAISE(ABORT, 'CRYPTO_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %sruntimes_fence_legacy_crypto_insert
BEFORE INSERT ON %sruntimes
FOR EACH ROW
WHEN NEW.runtime_crypto_level IS NULL
    AND (SELECT crypto_floor FROM %scluster_config WHERE cluster_config_id = 1) >= 2
BEGIN
    SELECT RAISE(ABORT, 'CRYPTO_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %sruntimes_fence_legacy_crypto_update
BEFORE UPDATE ON %sruntimes
FOR EACH ROW
WHEN NEW.runtime_crypto_level IS NULL
    AND (SELECT crypto_floor FROM %scluster_config WHERE cluster_config_id = 1) >= 2
BEGIN
    SELECT RAISE(ABORT, 'CRYPTO_LEVEL_BELOW_FLOOR');
END;
