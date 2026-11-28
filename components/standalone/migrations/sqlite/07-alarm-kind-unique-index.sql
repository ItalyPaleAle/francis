-- Separate plain alarm names from job idempotency keys by including alarm_kind in the unique index
DROP INDEX %sidx_alarms_ref;
CREATE UNIQUE INDEX %sidx_alarms_ref ON %salarms (alarm_kind, actor_type, actor_id, alarm_name);
