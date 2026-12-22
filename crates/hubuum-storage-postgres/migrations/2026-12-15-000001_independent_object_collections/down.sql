-- Refuse rollback if it would require transferring any objects.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE public.hubuumobject
    ADD CONSTRAINT hubuumobject_class_collection_fk
    FOREIGN KEY (hubuum_class_id, collection_id)
    REFERENCES public.hubuumclass (id, collection_id)
    DEFERRABLE INITIALLY DEFERRED;
