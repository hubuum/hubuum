SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '120s';

-- A NULL collection is the system scope. The UUID is an incarnation, never
-- a reusable integer or a configuration revision. No transport payloads here.
CREATE TABLE lifecycle_delivery_slots (
    subscription_uuid uuid PRIMARY KEY,
    collection_uuid uuid,
    gap_seconds integer NOT NULL CHECK (gap_seconds > 0),
    retire_at timestamptz,
    gap_revision bigint NOT NULL DEFAULT 0 CHECK (gap_revision >= 0),
    omitted bigint DEFAULT 0 CHECK (omitted BETWEEN 0 AND 9007199254740991),
    first_observed timestamptz,
    last_observed timestamptz,
    gap_until timestamptz,
    CHECK ((gap_revision = 0 AND omitted IS NOT DISTINCT FROM 0 AND
            first_observed IS NULL AND last_observed IS NULL AND gap_until IS NULL)
        OR (gap_revision > 0 AND (omitted IS NULL OR omitted > 0) AND
            first_observed IS NOT NULL AND last_observed IS NOT NULL AND gap_until IS NOT NULL AND
            first_observed <= last_observed AND last_observed < gap_until))
);
CREATE INDEX lifecycle_slots_by_scope ON lifecycle_delivery_slots (collection_uuid, subscription_uuid)
    WHERE retire_at IS NULL; -- hubuum-compat: bounded-transactional-index
CREATE INDEX lifecycle_slots_by_expiry ON lifecycle_delivery_slots (retire_at)
    WHERE retire_at IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- One row is one fixed 8192-byte reservation. Both charges end on DELETE.
CREATE TABLE lifecycle_delivery_reservations (
    event_uuid uuid NOT NULL REFERENCES events(event_id) ON DELETE RESTRICT,
    subscription_uuid uuid NOT NULL REFERENCES lifecycle_delivery_slots(subscription_uuid) ON DELETE RESTRICT,
    visibility_seconds integer NOT NULL CHECK (visibility_seconds > 0),
    purge_after timestamptz,
    PRIMARY KEY (event_uuid, subscription_uuid)
);
CREATE INDEX lifecycle_reservations_by_slot ON lifecycle_delivery_reservations (subscription_uuid); -- hubuum-compat: bounded-transactional-index
CREATE INDEX lifecycle_reservations_by_expiry ON lifecycle_delivery_reservations (purge_after)
    WHERE purge_after IS NOT NULL; -- hubuum-compat: bounded-transactional-index
