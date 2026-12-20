-- Execute as the reviewed publication schema/table owner.
BEGIN;
DO $guard$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rakyatdata_event_read'
        AND NOT rolcanlogin AND NOT rolsuper AND NOT rolcreatedb AND NOT rolcreaterole
        AND NOT rolreplication AND NOT rolbypassrls) THEN
        RAISE EXCEPTION 'event reader capability role missing or unsafe';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_auth_members WHERE member = 'rakyatdata_event_read'::regrole) THEN
        RAISE EXCEPTION 'event reader capability role must not inherit other roles';
    END IF;
END
$guard$;
GRANT USAGE ON SCHEMA rakyatdata TO rakyatdata_event_read;
GRANT SELECT (singleton_id, last_sequence, pruned_through)
    ON rakyatdata.event_counter TO rakyatdata_event_read;
GRANT SELECT (sequence, event_id, payload)
    ON rakyatdata.event_outbox TO rakyatdata_event_read;
COMMIT;
