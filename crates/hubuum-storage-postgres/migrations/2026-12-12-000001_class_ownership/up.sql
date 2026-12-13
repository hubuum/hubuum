-- Stop on inconsistent legacy rows. Only an operator can decide which
-- collection owns the data. Never transfer it as a side effect of upgrade.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE UNIQUE INDEX hubuumclass_id_collection_key ON public.hubuumclass (id, collection_id); -- hubuum-compat: bounded-transactional-index
ALTER TABLE public.hubuumobject
    ADD CONSTRAINT hubuumobject_class_collection_fk
    FOREIGN KEY (hubuum_class_id, collection_id)
    REFERENCES public.hubuumclass (id, collection_id)
    DEFERRABLE INITIALLY DEFERRED NOT VALID;
ALTER TABLE public.hubuumobject VALIDATE CONSTRAINT hubuumobject_class_collection_fk;
