DO $og_lake_unified_inline$
BEGIN
    IF (og_lake.host_status()::jsonb ->> 'unified_inline_sql_version') IS DISTINCT FROM '0.75' THEN
        RAISE EXCEPTION USING ERRCODE='0A000', MESSAGE='SQL0.75 needs native unified inline carriers';
    END IF;
END
$og_lake_unified_inline$;

CREATE FUNCTION og_lake.migrate_inline_deletes(regclass) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_migrate_inline_deletes' LANGUAGE C STRICT VOLATILE NOT FENCED
SET search_path = pg_catalog, pg_temp;
REVOKE ALL ON FUNCTION og_lake.migrate_inline_deletes(regclass) FROM PUBLIC;
COMMENT ON FUNCTION og_lake.migrate_inline_deletes(regclass) IS
'Move a native CREATE table position deletes into its first inline data carrier. Requires a standalone connection to the database.';
