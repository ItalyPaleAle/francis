-- Separate plain alarm names from job idempotency keys by including alarm_kind in the unique index
DROP INDEX %salarm_ref_idx;
CREATE UNIQUE INDEX %salarm_ref_idx ON %salarms (alarm_kind, actor_type, actor_id, alarm_name);
