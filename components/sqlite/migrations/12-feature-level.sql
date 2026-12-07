-- Minimum feature level across live hosts and runtimes
ALTER TABLE %scluster_config ADD COLUMN feature_floor integer NOT NULL DEFAULT 0 CHECK (feature_floor >= 0);

-- Feature level reported by each host and runtime
-- Left nullable without a default so writes from older releases (which omit the column) can be detected by triggers and counted as the baseline level 0
ALTER TABLE %shosts ADD COLUMN host_feature_level integer CHECK (host_feature_level >= 0);
ALTER TABLE %sruntimes ADD COLUMN runtime_feature_level integer CHECK (runtime_feature_level >= 0);

-- Reject writes that omit the feature level once the cluster floor is above the baseline level 0
CREATE TRIGGER %shosts_require_feature_level_insert
BEFORE INSERT ON %shosts
FOR EACH ROW
WHEN NEW.host_feature_level IS NULL
    AND (SELECT feature_floor FROM %scluster_config WHERE cluster_config_id = 1) > 0
BEGIN
    SELECT RAISE(ABORT, 'FEATURE_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %shosts_require_feature_level_update
BEFORE UPDATE ON %shosts
FOR EACH ROW
WHEN NEW.host_feature_level IS NULL
    AND (SELECT feature_floor FROM %scluster_config WHERE cluster_config_id = 1) > 0
BEGIN
    SELECT RAISE(ABORT, 'FEATURE_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %sruntimes_require_feature_level_insert
BEFORE INSERT ON %sruntimes
FOR EACH ROW
WHEN NEW.runtime_feature_level IS NULL
    AND (SELECT feature_floor FROM %scluster_config WHERE cluster_config_id = 1) > 0
BEGIN
    SELECT RAISE(ABORT, 'FEATURE_LEVEL_BELOW_FLOOR');
END;

CREATE TRIGGER %sruntimes_require_feature_level_update
BEFORE UPDATE ON %sruntimes
FOR EACH ROW
WHEN NEW.runtime_feature_level IS NULL
    AND (SELECT feature_floor FROM %scluster_config WHERE cluster_config_id = 1) > 0
BEGIN
    SELECT RAISE(ABORT, 'FEATURE_LEVEL_BELOW_FLOOR');
END;
