SET LOCAL lock_timeout = '5s';
LOCK TABLE lifecycle_delivery_slots IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM lifecycle_delivery_slots WHERE acknowledged_revision IS NOT NULL) THEN
        RAISE EXCEPTION 'Retained lifecycle gap acknowledgements prevent downgrade';
    END IF;
END $$;
ALTER TABLE lifecycle_delivery_slots
    DROP CONSTRAINT lifecycle_acknowledgement_complete,
    DROP COLUMN gap_id,
    DROP COLUMN source_generation,
    DROP COLUMN acknowledged_revision,
    DROP COLUMN acknowledged_configuration,
    DROP COLUMN acknowledged_generation,
    DROP COLUMN acknowledged_actor;
