-- Keep the separate cascading references to the object's class and collection.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE public.hubuumobject DROP CONSTRAINT hubuumobject_class_collection_fk; -- hubuum-compat: reviewed-offline-drop
