-- Never silently release retained delivery obligations on downgrade.
LOCK TABLE lifecycle_delivery_slots, lifecycle_delivery_reservations IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM lifecycle_delivery_slots) THEN
        RAISE EXCEPTION 'Drain lifecycle delivery reservations and tombstones before downgrading';
    END IF;
END $$;
DROP TABLE lifecycle_delivery_reservations;
DROP TABLE lifecycle_delivery_slots;
