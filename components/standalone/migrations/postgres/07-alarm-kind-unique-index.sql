-- Separate plain alarm names from job idempotency keys by replacing the 3-column unique constraint with a 4-column unique index including alarm_kind
DO $$
DECLARE
    c text;
BEGIN
    SELECT conname INTO c
    FROM pg_constraint
    WHERE conrelid = '%salarms'::regclass AND contype = 'u';
    IF c IS NOT NULL THEN
        EXECUTE format('ALTER TABLE %salarms DROP CONSTRAINT %I', c);
    END IF;
END $$;

CREATE UNIQUE INDEX %pidx_alarms_ref ON %salarms (alarm_kind, actor_type, actor_id, alarm_name);
