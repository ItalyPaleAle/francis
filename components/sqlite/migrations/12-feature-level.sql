-- The cluster feature floor: the lowest feature level among live hosts and runtimes, recorded so that it only ever rises
-- A feature introduced at level N is enabled cluster-wide once the floor reaches N, and from then on members below N can't join
-- Levels have no upper bound here, so later releases can add levels without a migration
ALTER TABLE %scluster_config ADD COLUMN feature_floor integer NOT NULL DEFAULT 1 CHECK (feature_floor >= 1);

-- Each member's feature level, the highest level it supports and can use right now
-- The columns are nullable and have no default on purpose: releases without feature levels leave them empty, which is how the fence triggers below recognize their writes, and how the floor counts them as level 1
ALTER TABLE %shosts ADD COLUMN host_feature_level integer CHECK (host_feature_level >= 1);
ALTER TABLE %sruntimes ADD COLUMN runtime_feature_level integer CHECK (runtime_feature_level >= 1);

-- Reject writes from releases without feature levels once the floor is above level 1, the level those releases are at
-- Those releases don't follow the floor, so letting them register hosts or renew their membership would leave members that lack features the rest of the cluster relies on
-- The triggers run only for rows without a level, which only releases without feature levels write
-- SQLite runs BEFORE INSERT triggers for upserts too, which covers the runtime membership upsert
CREATE TRIGGER %shosts_fence_legacy_release_insert
BEFORE INSERT ON %shosts
FOR EACH ROW
WHEN NEW.host_feature_level IS NULL
    AND (SELECT feature_floor FROM %scluster_config WHERE cluster_config_id = 1) > 1
BEGIN
    SELECT RAISE(ABORT, 'FEATURE_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %shosts_fence_legacy_release_update
BEFORE UPDATE ON %shosts
FOR EACH ROW
WHEN NEW.host_feature_level IS NULL
    AND (SELECT feature_floor FROM %scluster_config WHERE cluster_config_id = 1) > 1
BEGIN
    SELECT RAISE(ABORT, 'FEATURE_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %sruntimes_fence_legacy_release_insert
BEFORE INSERT ON %sruntimes
FOR EACH ROW
WHEN NEW.runtime_feature_level IS NULL
    AND (SELECT feature_floor FROM %scluster_config WHERE cluster_config_id = 1) > 1
BEGIN
    SELECT RAISE(ABORT, 'FEATURE_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %sruntimes_fence_legacy_release_update
BEFORE UPDATE ON %sruntimes
FOR EACH ROW
WHEN NEW.runtime_feature_level IS NULL
    AND (SELECT feature_floor FROM %scluster_config WHERE cluster_config_id = 1) > 1
BEGIN
    SELECT RAISE(ABORT, 'FEATURE_LEVEL_BELOW_FLOOR');
END;
