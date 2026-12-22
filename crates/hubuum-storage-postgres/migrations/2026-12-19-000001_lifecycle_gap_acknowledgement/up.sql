SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

-- One opaque review token per subscription slot. Acknowledgement never creates
-- another slot or extends its visibility. The receipt survives later omissions.
ALTER TABLE lifecycle_delivery_slots
    ADD COLUMN gap_id uuid NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN source_generation uuid NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN acknowledged_revision bigint,
    ADD COLUMN acknowledged_configuration bigint,
    ADD COLUMN acknowledged_generation uuid,
    ADD COLUMN acknowledged_actor uuid,
    ADD CONSTRAINT lifecycle_acknowledgement_complete CHECK (
        num_nonnulls(acknowledged_revision, acknowledged_configuration,
            acknowledged_generation, acknowledged_actor) = 0 OR (
        num_nonnulls(acknowledged_revision, acknowledged_configuration,
            acknowledged_generation, acknowledged_actor) = 4 AND
        acknowledged_revision BETWEEN 1 AND gap_revision - 1 AND
        acknowledged_configuration > 0
    )) NOT VALID;
ALTER TABLE lifecycle_delivery_slots VALIDATE CONSTRAINT lifecycle_acknowledgement_complete;
