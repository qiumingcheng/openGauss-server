/* Native DuckLake 1.1 catalog, inline DML and bounded local Parquet versions and position deletes. */
\echo Use "CREATE EXTENSION og_lake" to load this file. \quit

CREATE SCHEMA og_lake;
CREATE SCHEMA og_lake_internal;
REVOKE ALL ON SCHEMA og_lake_internal FROM PUBLIC;
GRANT USAGE ON SCHEMA og_lake TO PUBLIC;

CREATE FUNCTION og_lake.fdw_handler() RETURNS fdw_handler
AS 'MODULE_PATHNAME', 'og_lake_fdw_handler' LANGUAGE C STRICT NOT FENCED;
CREATE FUNCTION og_lake.fdw_validator(text[], oid) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_fdw_validator' LANGUAGE C STRICT NOT FENCED;
CREATE FOREIGN DATA WRAPPER og_lake_fdw
HANDLER og_lake.fdw_handler VALIDATOR og_lake.fdw_validator;

CREATE FUNCTION og_lake.host_status() RETURNS text
AS 'MODULE_PATHNAME', 'og_lake_host_status' LANGUAGE C VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake.host_status() IS
'Native inline DML and bounded local Parquet reads; file delete and version adapters remain gated';

CREATE FUNCTION og_lake.create_catalog(name, name, text, text) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_create_catalog' LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake.attach_catalog(name, name, text, boolean) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_unavailable' LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake.flush(regclass) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_flush' LANGUAGE C STRICT VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake.create_catalog(name, name, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake.attach_catalog(name, name, text, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake.flush(regclass) FROM PUBLIC;

CREATE FUNCTION og_lake_internal.test_maintenance_claim() RETURNS boolean
AS 'MODULE_PATHNAME', 'og_lake_test_maintenance_claim' LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake_internal.test_maintenance_release() RETURNS boolean
AS 'MODULE_PATHNAME', 'og_lake_test_maintenance_release' LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake_internal.test_catalog_guard_acquire(oid, boolean) RETURNS boolean
AS 'MODULE_PATHNAME', 'og_lake_test_catalog_guard_acquire' LANGUAGE C STRICT VOLATILE NOT FENCED;
CREATE FUNCTION og_lake_internal.test_catalog_guard_release(oid) RETURNS boolean
AS 'MODULE_PATHNAME', 'og_lake_test_catalog_guard_release' LANGUAGE C STRICT VOLATILE NOT FENCED;
CREATE FUNCTION og_lake_internal.test_xact_state() RETURNS text
AS 'MODULE_PATHNAME', 'og_lake_test_xact_state' LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake_internal.test_maintenance_claim() FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake_internal.test_maintenance_release() FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake_internal.test_catalog_guard_acquire(oid, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake_internal.test_catalog_guard_release(oid) FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake_internal.test_xact_state() FROM PUBLIC;

CREATE TABLE og_lake_internal.catalog_binding (
    server_oid oid PRIMARY KEY,
    metadata_schema_oid oid NOT NULL UNIQUE,
    catalog_id uuid NOT NULL UNIQUE,
    data_root text NOT NULL,
    credential_ref text,
    format_version text NOT NULL CHECK (format_version = '1.1'),
    read_only boolean NOT NULL,
    binding_generation bigint NOT NULL CHECK (binding_generation > 0),
    index_root text
);
CREATE TABLE og_lake_internal.table_binding (
    binding_id uuid PRIMARY KEY,
    server_oid oid NOT NULL REFERENCES og_lake_internal.catalog_binding(server_oid),
    table_id bigint NOT NULL CHECK (table_id >= 0),
    table_uuid uuid NOT NULL,
    schema_version bigint NOT NULL CHECK (schema_version >= 0),
    object_kind text NOT NULL CHECK (object_kind = 'relation' OR object_kind = 'partition'),
    state text NOT NULL CHECK (state = 'active'),
    read_only boolean NOT NULL,
    UNIQUE (server_oid, table_id),
    -- Host-private bounded flush round; all NULL means no active round.
    -- Actual payload births/partial_max remain standard DuckLake values.
    flush_birth_cutoff bigint,
    flush_carrier_oid oid,
    flush_source_schema bigint,
    flush_source_origin bigint
);
CREATE TABLE og_lake_internal.relation_binding (
    relation_oid oid PRIMARY KEY,
    binding_id uuid NOT NULL UNIQUE REFERENCES og_lake_internal.table_binding(binding_id) ON DELETE CASCADE
);
CREATE TABLE og_lake_internal.column_binding (
    binding_id uuid NOT NULL REFERENCES og_lake_internal.table_binding(binding_id) ON DELETE CASCADE,
    column_id bigint NOT NULL CHECK (column_id >= 0),
    attnum integer NOT NULL CHECK (attnum > 0),
    type_oid oid NOT NULL,
    typmod integer NOT NULL,
    collation_oid oid NOT NULL,
    codec_version integer NOT NULL CHECK (codec_version = 1),
    PRIMARY KEY (binding_id, column_id),
    UNIQUE (binding_id, attnum)
);
REVOKE ALL ON ALL TABLES IN SCHEMA og_lake_internal FROM PUBLIC;
CREATE OR REPLACE FUNCTION og_lake.attach_catalog(name, name, text, boolean) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_attach_catalog' LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake.attach_catalog(name, name, text, boolean) FROM PUBLIC;

CREATE FUNCTION og_lake_internal.test_precommit_insert(regclass, integer) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_test_precommit_insert' LANGUAGE C STRICT VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake_internal.test_precommit_insert(regclass, integer) IS
'Internal superuser-only probe: arm DEFAULT VALUES INSERT from a pre-commit callback; modes 0=first lake access,1=callback before lake,2=callback after lake';
REVOKE ALL ON FUNCTION og_lake_internal.test_precommit_insert(regclass, integer) FROM PUBLIC;

CREATE FUNCTION og_lake_internal.row_locator(anyelement) RETURNS bytea
AS 'MODULE_PATHNAME', 'og_lake_row_locator' LANGUAGE C STRICT STABLE NOT FENCED;
COMMENT ON FUNCTION og_lake_internal.row_locator(anyelement) IS
'Internal planner marker; execution requires a native lake scan slot and cannot reconstruct row identity from values';
REVOKE ALL ON FUNCTION og_lake_internal.row_locator(anyelement) FROM PUBLIC;

/* 0.5 adds host-local access policy; no DuckLake 1.1 metadata changes. */
CREATE TABLE og_lake_internal.metadata_relation (
    metadata_schema_oid oid NOT NULL,
    relation_oid oid PRIMARY KEY,
    relation_name name NOT NULL,
    UNIQUE (metadata_schema_oid, relation_name)
);
REVOKE ALL ON og_lake_internal.metadata_relation FROM PUBLIC;

CREATE TABLE og_lake_internal.access_policy (
    singleton boolean PRIMARY KEY,
    internal_owner_oid oid NOT NULL
);
REVOKE ALL ON og_lake_internal.access_policy FROM PUBLIC;
CREATE FUNCTION og_lake.configure_internal_owner(name) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_configure_internal_owner' LANGUAGE C STRICT VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake.configure_internal_owner(name) FROM PUBLIC;
COMMENT ON FUNCTION og_lake.configure_internal_owner(name) IS
'Administrator-only, one-time private metadata owner registration after explicit metadata ownership preparation; atomic with the caller transaction';

COMMENT ON FUNCTION og_lake.create_catalog(name, name, text, text) IS
'Administrator-only DuckLake 1.1 creation in the current transaction; requires configured private owner, unused absolute local root and NULL credential; creates no files';

COMMENT ON FOREIGN DATA WRAPPER og_lake_fdw IS
'Native DuckLake 1.1: inline DML and local Parquet versions with inline/Parquet position deletes; file DML publishes inline; bounded local flush; Puffin and physical GC unavailable';

COMMENT ON FUNCTION og_lake.flush(regclass) IS
'Bounded local inline data/history and file-position deletion flush; original identities/snapshots preserved; physical GC deferred';

CREATE FUNCTION og_lake.set_option(regclass, text, text) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_set_table_option' LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake.set_option(name, text, text) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_set_catalog_option' LANGUAGE C VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake.set_option(regclass, text, text) IS
'Table-owner positive data_inlining_row_limit; persistent standard metadata, caller transaction, no implicit snapshot or commit; no mixing with lake writes';
COMMENT ON FUNCTION og_lake.set_option(name, text, text) IS
'Administrator catalog-wide positive data_inlining_row_limit; existing table overrides win; caller transaction, no implicit snapshot or commit';

COMMENT ON FOREIGN DATA WRAPPER og_lake_fdw IS
'Native DuckLake 1.1: bounded inline/file DML and flush, positive inline configuration, transactional permanent-table RENAME; other ALTER and physical GC unavailable';

CREATE FUNCTION og_lake_internal._index_catalog_upgrade() RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_index_catalog_upgrade' LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake_internal._index_catalog_validate() RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_index_catalog_validate' LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake_internal._index_catalog_upgrade() FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake_internal._index_catalog_validate() FROM PUBLIC;
/* Included verbatim by the SQL0.15 installation and upgrade scripts.
 * Indexes are rebuildable host-owned derivatives, not ducklake_data_file rows.
 * No segment can become usable until an actual backend validates its objects.
 */
CREATE TABLE og_lake_internal.index_definition (
    index_uuid uuid PRIMARY KEY,
    binding_id uuid,
    index_name name NOT NULL,
    server_oid oid NOT NULL,
    table_id bigint NOT NULL CHECK (table_id >= 0),
    table_uuid uuid NOT NULL,
    column_id bigint NOT NULL CHECK (column_id >= 0),
    type_oid oid NOT NULL,
    collation_oid oid NOT NULL,
    definition_generation bigint NOT NULL CHECK (definition_generation > 0),
    definition_hash text NOT NULL,
    definition jsonb NOT NULL,
    registered_snapshot bigint NOT NULL CHECK (registered_snapshot >= 0),
    state text NOT NULL CHECK (state = 'ACTIVE'::text OR state = 'DROPPING'::text),
    inline_index_oid oid,
    CHECK (state = 'DROPPING'::text OR binding_id IS NOT NULL)
);
CREATE UNIQUE INDEX og_lake_index_definition_live_name
    ON og_lake_internal.index_definition(binding_id,index_name)
    WHERE state = 'ACTIVE'::text;

CREATE TABLE og_lake_internal.index_segment (
    segment_uuid uuid PRIMARY KEY,
    index_uuid uuid NOT NULL REFERENCES og_lake_internal.index_definition(index_uuid),
    definition_generation bigint NOT NULL CHECK (definition_generation > 0),
    build_token uuid NOT NULL,
    build_snapshot bigint NOT NULL CHECK (build_snapshot >= 0),
    source_manifest_hash text NOT NULL,
    algorithm_version integer NOT NULL CHECK (algorithm_version > 0),
    format_version integer NOT NULL CHECK (format_version > 0),
    artifact_root_uri text NOT NULL UNIQUE,
    manifest_hash text,
    state text NOT NULL CHECK (state = 'BUILDING'::text OR state = 'READY'::text OR
                              state = 'RETIRED'::text OR state = 'FAILED'::text),
    CHECK (state <> 'READY'::text OR manifest_hash IS NOT NULL),
    UNIQUE(segment_uuid,index_uuid,definition_generation)
);

CREATE TABLE og_lake_internal.index_coverage (
    segment_uuid uuid NOT NULL,
    source_file_id bigint NOT NULL CHECK (source_file_id >= 0),
    index_uuid uuid NOT NULL,
    definition_generation bigint NOT NULL CHECK (definition_generation > 0),
    source_checksum text NOT NULL,
    schema_mapping_hash text NOT NULL,
    physical_row_count bigint NOT NULL CHECK (physical_row_count >= 0),
    active boolean NOT NULL,
    source_file_bytes bigint NOT NULL CHECK (source_file_bytes >= 0),
    source_path text NOT NULL,
    PRIMARY KEY(segment_uuid,source_file_id),
    FOREIGN KEY(segment_uuid,index_uuid,definition_generation)
        REFERENCES og_lake_internal.index_segment(segment_uuid,index_uuid,definition_generation)
);
CREATE UNIQUE INDEX og_lake_index_coverage_one_live_source
    ON og_lake_internal.index_coverage(index_uuid,definition_generation,source_file_id)
    WHERE active;
REVOKE ALL ON og_lake_internal.index_definition,og_lake_internal.index_segment,
    og_lake_internal.index_coverage FROM PUBLIC;

CREATE TABLE og_lake_internal.partition_binding (
    parent_relid oid NOT NULL,
    leaf_partition_oid oid NOT NULL,
    partition_no integer NOT NULL CHECK (partition_no>0),
    binding_id uuid NOT NULL UNIQUE REFERENCES og_lake_internal.table_binding(binding_id) ON DELETE CASCADE,
    certified_snapshot bigint NOT NULL CHECK (certified_snapshot>=0),
    source_hash text NOT NULL,
    PRIMARY KEY(parent_relid,leaf_partition_oid)
);
REVOKE ALL ON TABLE og_lake_internal.partition_binding FROM PUBLIC;
DO $og_lake_partition_owner$
DECLARE target oid;
BEGIN
    SELECT (SELECT internal_owner_oid FROM og_lake_internal.access_policy WHERE singleton) INTO target;
    IF target IS NOT NULL THEN
        EXECUTE pg_catalog.format('ALTER TABLE og_lake_internal.partition_binding OWNER TO %I',pg_catalog.pg_get_userbyid(target));
    END IF;
END
$og_lake_partition_owner$;

/* 0.18: host-private reclaimable heap row heads; not DuckLake data or snapshots.
 * No FK is added to table_binding: DROP explicitly removes this registry in
 * the same transaction, and an INTERNAL host dependency owns each head heap. */
CREATE TABLE og_lake_internal.row_lock_binding (
    binding_id uuid PRIMARY KEY,
    relation_oid oid NOT NULL,
    row_head_oid oid NOT NULL UNIQUE,
    reclaim_cursor bigint NOT NULL,
    reclaim_round_end bigint NOT NULL,
    reclaim_scanned bigint NOT NULL,
    reclaimed_rows bigint NOT NULL,
    reclaim_rounds bigint NOT NULL,
    last_reclaim_at timestamptz,
    last_vacuum_at timestamptz,
    live_rows_estimate bigint,
    dead_rows_estimate bigint,
    head_bytes bigint,
    soft_budget_exceeded boolean NOT NULL,
    last_delete_xid bigint,
    oldest_xmin_observed bigint,
    leaf_partition_oid oid NOT NULL,
    partition_no integer NOT NULL,
    CONSTRAINT row_lock_binding_parent_leaf_key UNIQUE(relation_oid,leaf_partition_oid),
    CONSTRAINT row_lock_binding_partition_no_nonnegative CHECK(partition_no>=0),
    CONSTRAINT row_lock_binding_leaf_domain CHECK((leaf_partition_oid='0'::oid)=(partition_no=0))
) WITH (storage_type=astore,hasuids=false);
REVOKE ALL ON og_lake_internal.row_lock_binding FROM PUBLIC;
COMMENT ON TABLE og_lake_internal.row_lock_binding IS
'Exact canonical host binding to its stable ordinary heap row-head table. Head heaps survive flush; idle head rows are reclaimed with native tuple locks. Estimates and bytes are observations, never a physical hard quota.';

/* A configured0.13 private owner must own the new child tables before the
 * cross-domain FK is installed and the normal trust graph is checked. */
/* openGauss extension scripts execute utility statements, but skip SELECT.
 * DO is the standard utility entry for the protected C migration helper. */
DO $og_lake_index_upgrade$
BEGIN
    PERFORM og_lake_internal._index_catalog_upgrade();
END
$og_lake_index_upgrade$;
ALTER TABLE og_lake_internal.index_definition
    ADD CONSTRAINT og_lake_index_definition_binding_fk
    FOREIGN KEY(binding_id) REFERENCES og_lake_internal.table_binding(binding_id)
    ON DELETE SET NULL;
DO $og_lake_index_validate$
BEGIN
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_index_validate$;

CREATE FUNCTION og_lake.create_lake_index(regclass,name,jsonb) RETURNS uuid
AS 'MODULE_PATHNAME', 'og_lake_create_lake_index' LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake.drop_lake_index(uuid) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_drop_lake_index' LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake.lake_index_status(uuid) RETURNS text
AS 'MODULE_PATHNAME', 'og_lake_lake_index_status' LANGUAGE C VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake.create_lake_index(regclass,name,jsonb) IS
'Register one scalar integer/bigint definition in the caller transaction; does not build objects or enable indexed queries';
COMMENT ON FUNCTION og_lake.drop_lake_index(uuid) IS
'Retire the definition and its coverage/segments transactionally; retains artifacts and metadata for protected later cleanup';
COMMENT ON FUNCTION og_lake.lake_index_status(uuid) IS
'Owner-only metadata status; usable=false until an actual index backend is implemented and verified';

CREATE FUNCTION og_lake.build_lake_index(uuid) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_build_lake_index' LANGUAGE C VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake.build_lake_index(uuid) IS
'Build the host B-tree over the inline carrier transactionally; files remain scanned until a separate file backend is implemented';

COMMENT ON COLUMN og_lake_internal.catalog_binding.index_root IS
'Administrator-provisioned derived-index root; separate from all DuckLake data roots. NULL until explicitly configured.';
COMMENT ON FUNCTION og_lake.set_option(name, text, text) IS
'Catalog administrator: positive data_inlining_row_limit or independent canonical index_root. No implicit commit or business snapshot.';

CREATE FUNCTION og_lake_internal._row_lock_catalog_upgrade() RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_row_lock_catalog_upgrade' LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake_internal._row_lock_catalog_upgrade() FROM PUBLIC;
DO $og_lake_row_lock_upgrade$
BEGIN
    PERFORM og_lake_internal._row_lock_catalog_upgrade();
END
$og_lake_row_lock_upgrade$;

/* One synchronous logical batch only; VACUUM remains a host maintenance job. */
CREATE FUNCTION og_lake.reclaim_row_heads(regclass, integer) RETURNS bigint
AS 'MODULE_PATHNAME', 'og_lake_reclaim_row_heads' LANGUAGE C STRICT VOLATILE NOT FENCED;
GRANT EXECUTE ON FUNCTION og_lake.reclaim_row_heads(regclass, integer) TO PUBLIC;
COMMENT ON FUNCTION og_lake.reclaim_row_heads(regclass, integer) IS
'Table owner/admin: delete at most 1..512 idle stable row heads in the caller transaction; no commit or vacuum; cannot mix with lake DML, CREATE or flush.';

/* SQL0.19: host-only scheduling counters; DuckLake standard tables unchanged.
 * No defaults, user expressions, triggers or FK callbacks. Counters are
 * explicitly initialized and updated in the successful caller transaction. */
CREATE TABLE og_lake_internal.analyze_state (
    binding_id uuid PRIMARY KEY,
    relation_oid oid NOT NULL,
    table_uuid uuid NOT NULL,
    committed_changes bigint NOT NULL,
    analyzed_changes bigint NOT NULL,
    analyzed_snapshot bigint,
    last_success timestamptz,
    last_attempt timestamptz,
    retry_after timestamptz,
    last_error integer
);
REVOKE ALL ON TABLE og_lake_internal.analyze_state FROM PUBLIC;
/* Upgrade may already have a registered private owner. A fresh installation
 * leaves ownership to the usual configure_internal_owner handover. */
DO $og_lake_analyze_owner$
DECLARE target oid;
BEGIN
    /* The scalar subquery yields NULL for a fresh, unconfigured installation.
     * A bare SELECT INTO can raise NO_DATA_FOUND in openGauss. */
    SELECT (SELECT internal_owner_oid FROM og_lake_internal.access_policy WHERE singleton) INTO target;
    IF target IS NOT NULL THEN
        EXECUTE pg_catalog.format('ALTER TABLE og_lake_internal.analyze_state OWNER TO %I',pg_catalog.pg_get_userbyid(target));
    END IF;
END
$og_lake_analyze_owner$;

/* SQL0.21 adds transactional file rewrite without catalog shape changes. */
DO $og_lake_rewrite_runtime$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.21','0.22','0.23','0.24','0.25','0.26','0.29','0.30','0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.21 requires native lake runtime0.21,0.22,0.23,0.24 or0.25,0.26';
    END IF;
END
$og_lake_rewrite_runtime$;
CREATE FUNCTION og_lake.rewrite_data_files(regclass,bigint[]) RETURNS void
AS 'MODULE_PATHNAME','og_lake_rewrite_data_files' LANGUAGE C VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake.rewrite_data_files(regclass,bigint[]) IS
'Table owner/admin: rewrite one or two complete current files in this transaction; preserve stable row/version identity, retain historical source intervals, abort on concurrent selected-file changes. No physical GC or transaction switch.';

/* SQL0.22 adds the first standard identity file-partition slice. */
DO $og_lake_partition_runtime$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.22','0.23','0.24','0.25','0.26','0.29','0.30','0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.22 requires native lake runtime0.22,0.23,0.24 or0.25,0.26';
    END IF;
END
$og_lake_partition_runtime$;
CREATE FUNCTION og_lake.set_partition(scope regclass, partition_by text[])
RETURNS void AS 'MODULE_PATHNAME','og_lake_set_partition'
LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake.reset_partition(scope regclass)
RETURNS void AS 'MODULE_PATHNAME','og_lake_reset_partition'
LANGUAGE C VOLATILE NOT FENCED;
CREATE FUNCTION og_lake.get_partition(scope regclass,
    OUT partition_key_index bigint, OUT column_name text, OUT transform text)
RETURNS SETOF record AS 'MODULE_PATHNAME','og_lake_get_partition'
LANGUAGE C STABLE NOT FENCED;
-- All endpoints enforce target ownership/current trusted catalog internally.

/* SQL23 native RANGE parent read and bounded inline INSERT. */
DO $og_lake_native_parent_runtime$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.23','0.24','0.25','0.26','0.29','0.30','0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.23 requires native lake runtime0.23,0.24 or0.25,0.26';
    END IF;
END
$og_lake_native_parent_runtime$;
CREATE FUNCTION og_lake.bind_native_partition_readonly(parent regclass, server name,
    native_leaves oid[], lake_tables bigint[])
RETURNS void AS 'MODULE_PATHNAME','og_lake_bind_native_partition_readonly'
LANGUAGE C VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake.bind_native_partition_readonly(regclass,name,oid[],bigint[]) IS
'Isolated development slice: administrator+parent owner; two real empty native RANGE leaves; complete bounded readonly certification at one exact lake head; no DML/ALTER/recertification; no autonomous commit.';

CREATE FUNCTION og_lake.enable_native_partition_insert(parent regclass)
RETURNS void AS 'MODULE_PATHNAME','og_lake_enable_native_partition_insert'
LANGUAGE C VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake.enable_native_partition_insert(regclass) IS
'Administrator+parent owner: atomically enable bounded inline parent INSERT after complete readonly certification; no snapshot or independent commit; commit mode change before business DML. No partition UPDATE/DELETE/COPY or direct-file support.';

DO $og_lake_native_parent_validate$
BEGIN
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_native_parent_validate$;

/* Explicit known binary compatibility; installed SQL controls capabilities. */
DO $og_lake_native_parent_runtime_0_24$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.24','0.25','0.26','0.29','0.30','0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.24 requires its reviewed native lake runtime';
    END IF;
END
$og_lake_native_parent_runtime_0_24$;
COMMENT ON FUNCTION og_lake.bind_native_partition_readonly(regclass,name,oid[],bigint[]) IS
'Administrator and parent owner: certify two real empty native RANGE leaves and their bounded lake sources in the caller transaction. This entry leaves the parent read-only; no autonomous commit.';
COMMENT ON FUNCTION og_lake.enable_native_partition_insert(regclass) IS
'Administrator and parent owner: enable the coordinated installed-version write capabilities after readonly certification. SQL0.23 permits inline INSERT; SQL0.24/0.25 also permit bounded RC UPDATE/DELETE and serial COPY FROM. Commit mode change before business DML; no direct-file INSERT, indexes, SMP or arbitrary partition DDL.';
DO $og_lake_native_parent_validate$
BEGIN
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_native_parent_validate$;

/* SQL25 enables whole-parent manual ANALYZE. Its helper locks and
 * validates every existing native parent before transactionally
 * invalidating stale parent/leaf statistics. A busy parent raises
 * 55P03 and rolls back the entire upgrade; no skipped parents. */
/* Explicit known binary compatibility; installed SQL controls capabilities. */
DO $og_lake_native_parent_runtime_0_25$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.25','0.26','0.29','0.30','0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.25 requires its reviewed native lake runtime';
    END IF;
END
$og_lake_native_parent_runtime_0_25$;
CREATE FUNCTION og_lake_internal._native_parent_statistics_upgrade()
RETURNS void AS 'MODULE_PATHNAME','og_lake_native_parent_statistics_upgrade'
LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake_internal._native_parent_statistics_upgrade() FROM PUBLIC;

/* Use DO/PERFORM, as existing native upgrade scripts do. This OG executor
 * does not run an ordinary top-level SELECT from an extension script.
 * No table/data/format changes; retain the existing private owner and shape.
 * The C function authenticates CurrentExtensionObject and actual targetA.
 */
DO $og_lake_native_statistics_upgrade$
BEGIN
    PERFORM og_lake_internal._index_catalog_validate();
    PERFORM og_lake_internal._native_parent_statistics_upgrade();
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_native_statistics_upgrade$;


/* SQL26 adds bounded typed native-parent synchronization-head maintenance.
 * This version changes no DuckLake format, binding shape or allocator state. */
DO $og_lake_native_parent_runtime_0_26$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.26','0.29','0.30','0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.26 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_native_parent_runtime_0_26$;
COMMENT ON FUNCTION og_lake.reclaim_row_heads(regclass,integer) IS
'Owner-only bounded synchronization-head reclamation in the caller transaction. SQL0.26 also supports one typed native-parent leaf per call; at most512 keys, busy heads skipped. No business-row deletion, implicit commit, VACUUM or lake-file GC.';

/* Ordinary lake file partitions only. Native partition semantics retain SQL26.
 * 0.27/0.28 were private uninstalled candidates; this upgrade is directly26->29.
 * Standard DuckLake directory tables and the host binding shape are unchanged. */
DO $og_lake_file_partition_runtime_0_29$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.29','0.30','0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.29 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_file_partition_runtime_0_29$;
COMMENT ON FUNCTION og_lake.set_partition(regclass,text[]) IS
'Owner-only ordered top-level identity keys (bool, int2, int4, int8, text). SET/RESET require no registered inline carrier. Files record each ordered key in standard DuckLake metadata. No native database partition change.';

/* Ordinary DuckLake bucket file partitions. Existing parent bits remain SQL26.
 * This is the direct29->30 path; uninstalled private27/28 are not inherited.
 * Standard metadata tables, SDK ABI and the existing two-argument API are unchanged. */
DO $og_lake_bucket_runtime_0_30$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.30','0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.30 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_bucket_runtime_0_30$;
CREATE FUNCTION og_lake.set_partition(scope regclass, partition_by text[], transforms text[])
RETURNS void AS 'MODULE_PATHNAME','og_lake_set_partition'
LANGUAGE C VOLATILE CALLED ON NULL INPUT NOT FENCED;
COMMENT ON FUNCTION og_lake.set_partition(regclass,text[],text[]) IS
'Owner-only ordered partition columns and corresponding identity/bucket(N) transforms. N is1..2147483647; bool/int2/int4/int8/UTF8 text only. SET/RESET require no registered inline carrier. Standard DuckLake file metadata; original two-argument identity API remains unchanged.';

/* Finite temporal business fields use standard DuckLake format1.1.
 * Existing metadata tables, bucket APIs and exact SQL26 parent bits are unchanged.
 * This script does not certify arbitrary external VARCHAR producer sessions. */
DO $og_lake_temporal_runtime_0_31$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.31','0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.31 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_temporal_runtime_0_31$;

/* Standard DuckLake format1.1 calendar/epoch file partition rules.
 * SQL31 temporal fields and exact SQL26 native-parent bits are preserved.
 * No new SQL callable, private format, provenance marker or transaction commit. */
DO $og_lake_time_partition_runtime_0_32$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.32','0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.32 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_time_partition_runtime_0_32$;

/* SQL33 reserves time-file equality/NULL proof admission. SQL32 data
 * transformations and SQL26 native-parent rights are unchanged. Query proof
 * admission is independently controlled by its qualified installed-SQL gate. */
DO $og_lake_time_prune_runtime_0_33$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.33','0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.33 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_time_prune_runtime_0_33$;

/* SQL34 changes only ordinary native CREATE source evolution admission.
 * Existing descriptors/row identities are read from standard SQL metadata;
 * no new persistent table, locator ABI or public maintenance function exists. */
DO $og_lake_evolution_runtime_0_34$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.34','0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.34 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_evolution_runtime_0_34$;

/* SQL35 admits ordinary native CREATE first-modify refresh, partitioned
 * direct INSERT and monotone epoch range proofs. No persisted schema change,
 * new SDK ABI, native-parent right or public function is introduced. */
DO $og_lake_core_runtime_0_35$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.35', '0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.35 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_core_runtime_0_35$;

/* SQL36 adds logical DROP for ordinary native CREATE bindings. ATTACH and
 * retained SQL keep host-only detach. Eight standard metadata lifetimes end in
 * the host commit; no carrier/file deletion or new persistent schema. */
DO $og_lake_drop_runtime_0_36$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.36','0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.36 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_drop_runtime_0_36$;

/* SQL37 adds one nullable flat scalar column to an ordinary protected CREATE
 * table, preserving field IDs, historical physical schemas and initial NULLs.
 * No default expression, DROP COLUMN, SDK ABI or native-parent expansion. */
DO $og_lake_add_runtime_0_37$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.37','0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.37 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_add_runtime_0_37$;

/* SQL38 permits bounded transaction-private tuple payload spill for ordinary
 * native lake DML. Stable IDs/publication, SDK and native-parent rights stay.
 * Old installed SQL retains its 64 MiB resident write-set refusal. */
DO $og_lake_spill_runtime_0_38$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.38','0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.38 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_spill_runtime_0_38$;

/* SQL39 adds one nullable bool/int2/int4/int8/text column with a literal
 * default on ordinary protected CREATE. Initial and current values remain
 * distinct standard fields; old installed SQL keeps its NULL-only ADD gate. */
DO $og_lake_literal_default_runtime_0_39$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.39','0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.39 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_literal_default_runtime_0_39$;
/* SQL40 adds ordinary protected CREATE and single-column SET/DROP NOT NULL.
 * Existing physical versions stay nullable. Host planning and actual execution
 * both verify current host constraints against their own statement snapshot. */
DO $og_lake_not_null_runtime_0_40$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.40','0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.40 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_not_null_runtime_0_40$;
/* SQL41 changes only the current literal default of a committed ordinary
 * protected CREATE column. Stable ID and immutable initial value are retained. */
DO $og_lake_alter_default_runtime_0_41$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.41','0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.41 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_alter_default_runtime_0_41$;
/* Restricted top-level scalar DROP preserves stable IDs and physical history. */
DO $og_lake_drop_column_runtime_0_42$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.42','0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.42 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_drop_column_runtime_0_42$;

/* Raw BYTEA business values use the existing SDK binary ABI and standard BLOB. */
DO $og_lake_binary_runtime_0_43$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.43','0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.43 requires its reviewed native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_binary_runtime_0_43$;

/* SQL44 admits logical BYTEA NOT NULL only; existing BLOB physical fields,
 * historical NULLs, ABI, column IDs and literal-default rules are unchanged. */
DO $og_lake_binary_not_null_runtime_0_44$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.44','0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'binary_not_null_constraints')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.44 requires its reviewed BYTEA NOT NULL native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_binary_not_null_runtime_0_44$;

/* SQL45 adds bounded standard BLOB literal defaults in Native only.
 * The 1 MiB limit is ENCODED metadata text (fully escaped payload <=256 KiB).
 * SDK ABI/capabilities, Parquet format, initial history and ADD NOT NULL stay unchanged. */
DO $og_lake_binary_literal_default_runtime_0_45$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.45','0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'binary_literal_defaults')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.45 requires its reviewed BYTEA literal-default native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_binary_literal_default_runtime_0_45$;

/* SQL46 adds exact same-type INT2 scalar indexes only. Existing signed
 * INT64 page/dictionary layout, hashes, SDK ABI and source visibility stay fixed. */
DO $og_lake_int2_scalar_runtime_0_46$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.46','0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'int2_scalar_indexes')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.46 requires its reviewed INT2 scalar-index native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_int2_scalar_runtime_0_46$;

/* SQL47 adds only plain full-scan INT2 native row Stream execution.
 * Original slots, snapshots, immutable whole-file tasks and join cleanup stay.
 * INT2 index/ANN SMP, Vec, PQ, temporal and partition expansion remain closed. */
DO $og_lake_int2_row_smp_runtime_0_47$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.47','0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'int2_row_smp')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.47 requires its reviewed plain INT2 row-SMP native lake runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_int2_row_smp_runtime_0_47$;

/* SQL48: preserve one historical spec and complete key for1/2 source rewrite. */
DO $og_lake_partition_rewrite_runtime_0_48$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.48','0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'partitioned_file_rewrite')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.48 requires its reviewed same-key partition rewrite native runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_partition_rewrite_runtime_0_48$;

/* SQL49: protected native CREATE with authenticated typed literal defaults. */
DO $og_lake_create_default_runtime_0_49$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.49','0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'create_literal_defaults')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.49 requires its reviewed native CREATE literal-default runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_create_default_runtime_0_49$;

/* SQL50 only: lossless logical expiry. No cleanup/physical file deletion. */
CREATE FUNCTION og_lake.expire_snapshots(catalog_name name,
    versions bigint[] DEFAULT NULL, older_than timestamptz DEFAULT NULL,
    dry_run boolean DEFAULT true)
RETURNS TABLE(snapshot_id bigint, snapshot_time timestamptz, schema_version bigint,
    next_catalog_id bigint, next_file_id bigint)
AS 'MODULE_PATHNAME', 'og_lake_expire_snapshots' LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake.expire_snapshots(name,bigint[],timestamptz,boolean) FROM PUBLIC;
COMMENT ON FUNCTION og_lake.expire_snapshots(name,bigint[],timestamptz,boolean) IS
'Bounded logical snapshot expiry; defaults to preview; current head and native certificate anchors protected; all changes, inline data and files retained; locks last to caller commit';
DO $og_lake_snapshot_expiry_runtime_0_50$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.50','0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'logical_snapshot_expiry')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.50 requires its reviewed logical snapshot expiry native runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_snapshot_expiry_runtime_0_50$;

/* SQL51 widens only explicit bounded same-group file rewrite. */
DO $og_lake_bounded_multi_rewrite_runtime_0_51$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.51','0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'bounded_multi_file_rewrite')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'bounded_multi_file_rewrite_max_sources')::integer,0) <> 16 THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.51 requires its reviewed bounded same-group rewrite native runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_bounded_multi_rewrite_runtime_0_51$;

/* SQL52 adds only ordinary serial UUID16 business values. */
DO $og_lake_uuid_runtime_0_52$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.52','0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'uuid_business_type')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'uuid_sdk_type')::integer,0) <> 13
       OR COALESCE((og_lake.host_status()::jsonb ->> 'uuid_bytes')::integer,0) <> 16 THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.52 requires its reviewed UUID16 native runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_uuid_runtime_0_52$;

/* SQL53 adds ordinary serial JSON text values; no catalog schema change. */
DO $og_lake_json_runtime_0_53$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.53','0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'json_business_type')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'json_sdk_type')::integer,0) <> 14 THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.53 requires its reviewed physical JSON native runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_json_runtime_0_53$;

/* SQL54 adds finite numeric(p,s) with exact standard decimal128 parameters.
 * The host codec applies no rounding; no catalog schema or row-ID change. */
DO $og_lake_numeric_runtime_0_54$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.54','0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'numeric_business_type')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'numeric_sdk_type')::integer,0) <> 15
       OR COALESCE((og_lake.host_status()::jsonb ->> 'numeric_optional_sdk_abi')::integer,0) <> 5 THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.54 requires its reviewed exact decimal128 native runtime';
    END IF;
    PERFORM og_lake_internal._index_catalog_validate();
END
$og_lake_numeric_runtime_0_54$;

/* SQL55: read-only standard snapshot information, no catalog-format change. */
DO $og_lake_snapshot_metadata_runtime_0_55$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.55','0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'snapshot_metadata')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'snapshot_metadata_sql_version') <> '0.55',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.55 requires its reviewed public snapshot metadata runtime';
    END IF;
END
$og_lake_snapshot_metadata_runtime_0_55$;

CREATE FUNCTION og_lake.current_snapshot(catalog_name name)
RETURNS TABLE(id bigint)
AS 'MODULE_PATHNAME', 'og_lake_current_snapshot'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;
CREATE FUNCTION og_lake.snapshots(catalog_name name)
RETURNS TABLE(snapshot_id bigint, snapshot_time timestamptz,
              schema_version bigint, changes jsonb,
              author text, commit_message text, commit_extra_info text)
AS 'MODULE_PATHNAME', 'og_lake_snapshots'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;
REVOKE ALL ON FUNCTION og_lake.current_snapshot(name) FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake.snapshots(name) FROM PUBLIC;

/* SQL56: logical-session last_committed_snapshot, no catalog-format change. */
DO $og_lake_last_committed_snapshot_runtime_0_56$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.56','0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'last_committed_snapshot')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'last_committed_snapshot_sql_version') <> '0.56',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.56 requires its reviewed last_committed_snapshot runtime';
    END IF;
END
$og_lake_last_committed_snapshot_runtime_0_56$;

CREATE FUNCTION og_lake.last_committed_snapshot(catalog_name name)
RETURNS TABLE(id bigint)
AS 'MODULE_PATHNAME', 'og_lake_last_committed_snapshot'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;
REVOKE ALL ON FUNCTION og_lake.last_committed_snapshot(name) FROM PUBLIC;

/* SQL57: serial read-only native time_travel(regclass, bigint/timestamptz), no catalog-format change. */
DO $og_lake_time_travel_runtime_0_57$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.57','0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'time_travel')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'time_travel_sql_version') <> '0.57',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.57 requires its reviewed time_travel runtime';
    END IF;
END
$og_lake_time_travel_runtime_0_57$;

CREATE FUNCTION og_lake.time_travel(scope regclass, version bigint)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'og_lake_time_travel_version'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.time_travel(scope regclass, at_time timestamptz)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'og_lake_time_travel_timestamp'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

GRANT EXECUTE ON FUNCTION og_lake.time_travel(regclass, bigint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.time_travel(regclass, timestamptz) TO PUBLIC;

/* SQL58: serial read-only public CDC change-feed functions
 * table_insertions / table_deletions / table_changes over (regclass, bigint, bigint)
 * and (regclass, timestamptz, timestamptz), no catalog-format change. */
DO $og_lake_table_changes_runtime_0_58$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.58','0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'table_changes')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'table_changes_sql_version') <> '0.58',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.58 requires its reviewed table_changes runtime';
    END IF;
END
$og_lake_table_changes_runtime_0_58$;

CREATE FUNCTION og_lake.table_insertions(
    scope regclass, start_snapshot bigint, end_snapshot bigint)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'og_lake_table_insertions_version'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.table_insertions(
    scope regclass, start_snapshot timestamptz, end_snapshot timestamptz)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'og_lake_table_insertions_timestamp'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.table_deletions(
    scope regclass, start_snapshot bigint, end_snapshot bigint)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'og_lake_table_deletions_version'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.table_deletions(
    scope regclass, start_snapshot timestamptz, end_snapshot timestamptz)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'og_lake_table_deletions_timestamp'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.table_changes(
    scope regclass, start_snapshot bigint, end_snapshot bigint)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'og_lake_table_changes_version'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.table_changes(
    scope regclass, start_snapshot timestamptz, end_snapshot timestamptz)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'og_lake_table_changes_timestamp'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

GRANT EXECUTE ON FUNCTION og_lake.table_insertions(regclass, bigint, bigint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.table_insertions(regclass, timestamptz, timestamptz) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.table_deletions(regclass, bigint, bigint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.table_deletions(regclass, timestamptz, timestamptz) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.table_changes(regclass, bigint, bigint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.table_changes(regclass, timestamptz, timestamptz) TO PUBLIC;

/* SQL59: transaction-scoped read-only snapshot binding og_lake.bind_snapshot,
 * generational og_lake.rebuild_lake_index, DuckLake-compatible metadata functions
 * (table_info, list_files, options), and privilege-filtered public management status
 * views (catalog_status, table_status, index_status). No catalog-format change. */
DO $og_lake_bind_snapshot_runtime_0_59$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.59','0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'bind_snapshot')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'bind_snapshot_sql_version') <> '0.59',true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'management_status_views')::boolean,false)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'rebuild_lake_index')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.59 requires its reviewed bind_snapshot and management-views runtime';
    END IF;
END
$og_lake_bind_snapshot_runtime_0_59$;

CREATE FUNCTION og_lake.bind_snapshot(server_name name, snapshot_id bigint)
RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_bind_snapshot'
LANGUAGE C VOLATILE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;
COMMENT ON FUNCTION og_lake.bind_snapshot(name, bigint) IS
'Pin a read-only historical snapshot on server_name before the first lake access in an explicit READ COMMITTED transaction block; rejects writes/DDL/maintenance and unmapped columns.';

CREATE FUNCTION og_lake.rebuild_lake_index(index_id uuid)
RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_rebuild_lake_index'
LANGUAGE C VOLATILE NOT FENCED;
COMMENT ON FUNCTION og_lake.rebuild_lake_index(uuid) IS
'Advance index definition_generation transactionally, retire prior segments/coverage without deleting reader-pinned artifacts, and build new-generation coverage.';

CREATE FUNCTION og_lake.table_info(catalog_name name)
RETURNS TABLE(
    table_name text,
    schema_id bigint,
    table_id bigint,
    table_uuid uuid,
    file_count bigint,
    file_size_bytes bigint,
    delete_file_count bigint,
    delete_file_size_bytes bigint
)
AS 'MODULE_PATHNAME', 'og_lake_table_info'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.list_files(
    scope regclass,
    snapshot_version bigint DEFAULT NULL,
    snapshot_time timestamptz DEFAULT NULL
)
RETURNS TABLE(
    data_file text,
    data_file_size_bytes bigint,
    data_file_footer_size bigint,
    data_file_encryption_key bytea,
    delete_file text,
    delete_file_size_bytes bigint,
    delete_file_footer_size bigint,
    delete_file_encryption_key bytea
)
AS 'MODULE_PATHNAME', 'og_lake_list_files'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.options(catalog_name name)
RETURNS TABLE(
    option_name text,
    description text,
    value text,
    scope text,
    scope_entry text
)
AS 'MODULE_PATHNAME', 'og_lake_options'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.get_catalog_status()
RETURNS TABLE(
    server_name name,
    server_oid oid,
    catalog_id uuid,
    format_version text,
    read_only boolean,
    credential_configured boolean,
    index_root_configured boolean,
    visible_snapshot bigint,
    bound_snapshot bigint,
    last_committed_snapshot bigint,
    bound_table_count bigint,
    auto_maintenance_enabled boolean,
    capabilities jsonb
)
AS 'MODULE_PATHNAME', 'og_lake_catalog_status_rows'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.get_table_status()
RETURNS TABLE(
    server_name name,
    relation regclass,
    schema_name name,
    table_name name,
    table_id bigint,
    table_uuid uuid,
    object_kind text,
    read_only boolean,
    effective_snapshot bigint,
    schema_version bigint,
    active_data_files bigint,
    active_data_bytes bigint,
    active_delete_files bigint,
    active_delete_bytes bigint,
    inline_carrier_count integer,
    inline_row_limit bigint,
    partition_keys integer,
    active_indexes bigint,
    flush_round_active boolean,
    reclaimed_row_heads bigint,
    analyze_committed_changes bigint,
    analyze_analyzed_changes bigint,
    analyze_snapshot bigint,
    analyze_last_success timestamptz,
    analyze_last_error integer
)
AS 'MODULE_PATHNAME', 'og_lake_table_status_rows'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE FUNCTION og_lake.get_index_status()
RETURNS TABLE(
    index_uuid uuid,
    server_name name,
    relation regclass,
    index_name name,
    state text,
    kind text,
    method text,
    metric text,
    column_id bigint,
    column_name name,
    definition_generation bigint,
    registered_snapshot bigint,
    inline_index_ready boolean,
    ready_segments bigint,
    building_segments bigint,
    failed_segments bigint,
    retired_segments bigint,
    covered_files integer,
    uncovered_files integer,
    usable boolean,
    reason text
)
AS 'MODULE_PATHNAME', 'og_lake_index_status_rows'
LANGUAGE C STABLE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

CREATE VIEW og_lake.catalog_status AS SELECT * FROM og_lake.get_catalog_status();
CREATE VIEW og_lake.table_status AS SELECT * FROM og_lake.get_table_status();
CREATE VIEW og_lake.index_status AS SELECT * FROM og_lake.get_index_status();

GRANT EXECUTE ON FUNCTION og_lake.bind_snapshot(name, bigint) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.rebuild_lake_index(uuid) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.table_info(name) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.list_files(regclass, bigint, timestamptz) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.options(name) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.get_catalog_status() TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.get_table_status() TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.get_index_status() TO PUBLIC;
GRANT SELECT ON og_lake.catalog_status, og_lake.table_status, og_lake.index_status TO PUBLIC;

/* SQL60: DuckLake-compatible og_lake.merge_adjacent_files, persistent
 * target_file_size / auto_compact options, automatic background small-file merge,
 * and cross-schema-evolution (ADD/DROP COLUMN) multi-file & partitioned rewrite. */
DO $og_lake_merge_adjacent_runtime_0_60$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.60','0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'merge_adjacent_files')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'merge_adjacent_sql_version') <> '0.60',true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'cross_evolution_rewrite')::boolean,false)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'target_file_size_option')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.60 requires its reviewed merge_adjacent_files and cross-evolution rewrite runtime';
    END IF;
END
$og_lake_merge_adjacent_runtime_0_60$;

CREATE FUNCTION og_lake.merge_adjacent_files(
    relation regclass,
    max_files integer DEFAULT 16,
    target_file_size bigint DEFAULT NULL
)
RETURNS TABLE(
    schema_name text,
    table_name text,
    files_processed bigint,
    files_created bigint
)
AS 'MODULE_PATHNAME', 'og_lake_merge_adjacent_files'
LANGUAGE C VOLATILE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

COMMENT ON FUNCTION og_lake.merge_adjacent_files(regclass, integer, bigint) IS
'Greedy adjacent small-file compaction within each partition group toward target_file_size while preserving original row_id and birth_snapshot history.';

GRANT EXECUTE ON FUNCTION og_lake.merge_adjacent_files(regclass, integer, bigint) TO PUBLIC;

/* SQL61: Read-only external Parquet/CSV file foreign tables (og_lake_file_fdw)
 * confined by kernel openat2 anchor-fd roots and public schema inference. */
DO $og_lake_external_file_runtime_0_61$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.61','0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'external_file_fdw')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'external_file_sql_version') <> '0.61',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.61 requires its reviewed external_file_fdw runtime';
    END IF;
END
$og_lake_external_file_runtime_0_61$;

CREATE FUNCTION og_lake.file_fdw_handler() RETURNS fdw_handler
AS 'MODULE_PATHNAME', 'og_lake_file_fdw_handler' LANGUAGE C STRICT NOT FENCED;

CREATE FUNCTION og_lake.file_fdw_validator(text[], oid) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_file_fdw_validator' LANGUAGE C STRICT NOT FENCED;

CREATE FOREIGN DATA WRAPPER og_lake_file_fdw
HANDLER og_lake.file_fdw_handler VALIDATOR og_lake.file_fdw_validator;

REVOKE ALL ON FOREIGN DATA WRAPPER og_lake_file_fdw FROM PUBLIC;

CREATE FUNCTION og_lake.describe_external_file(
    server_name name,
    path text,
    format text DEFAULT NULL,
    header boolean DEFAULT true,
    delimiter text DEFAULT ','
)
RETURNS TABLE(
    column_name text,
    column_type text,
    nullable boolean,
    physical_ordinal integer
)
AS 'MODULE_PATHNAME', 'og_lake_describe_external_server_file'
LANGUAGE C VOLATILE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

COMMENT ON FUNCTION og_lake.describe_external_file(name, text, text, boolean, text) IS
'Inspect an external Parquet or CSV file beneath a trusted og_lake_file_fdw server external_root and return inferred column schema without catalog writes.';

CREATE FUNCTION og_lake.describe_external_file(
    path text
)
RETURNS TABLE(
    column_name text,
    column_type text,
    nullable boolean,
    physical_ordinal integer
)
AS 'MODULE_PATHNAME', 'og_lake_describe_external_path_file'
LANGUAGE C VOLATILE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

COMMENT ON FUNCTION og_lake.describe_external_file(text) IS
'Inspect an authorized standalone Parquet or CSV file path and return inferred column schema without catalog writes.';

CREATE FUNCTION og_lake.describe_external_path(
    path text,
    format text DEFAULT NULL,
    header boolean DEFAULT true,
    delimiter text DEFAULT ','
)
RETURNS TABLE(
    column_name text,
    column_type text,
    nullable boolean,
    physical_ordinal integer
)
AS 'MODULE_PATHNAME', 'og_lake_describe_external_path_file'
LANGUAGE C VOLATILE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

COMMENT ON FUNCTION og_lake.describe_external_path(text, text, boolean, text) IS
'Inspect an external Parquet or CSV file path authorized under server file privileges / safe_data_path with explicit format options.';

CREATE FUNCTION og_lake.external_file_info(
    server_name name,
    path text,
    format text DEFAULT NULL
)
RETURNS TABLE(
    format text,
    file_bytes bigint,
    row_count bigint,
    row_group_count integer,
    column_count integer
)
AS 'MODULE_PATHNAME', 'og_lake_external_file_info'
LANGUAGE C VOLATILE NOT FENCED SECURITY INVOKER
SET search_path = pg_catalog, pg_temp;

COMMENT ON FUNCTION og_lake.external_file_info(name, text, text) IS
'Return read-only size and Parquet footer population metadata for an external file beneath an og_lake_file_fdw server root.';

GRANT EXECUTE ON FUNCTION og_lake.describe_external_file(name, text, text, boolean, text) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.describe_external_file(text) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.describe_external_path(text, text, boolean, text) TO PUBLIC;
GRANT EXECUTE ON FUNCTION og_lake.external_file_info(name, text, text) TO PUBLIC;

/* SQL62: Controlled local Parquet/CSV COPY FROM/TO into heap, foreign, and
 * native/file-partitioned DuckLake tables over openat2-confined paths. */
DO $og_lake_copy_io_runtime_0_62$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.62','0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'copy_io')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'copy_io_sql_version') <> '0.62',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.62 requires its reviewed controlled Parquet/CSV COPY I/O runtime';
    END IF;
END
$og_lake_copy_io_runtime_0_62$;

/* SQL63 (PGL-3): Expanded DuckLake file partition types (UUID/NUMERIC/DATE/temporal/BYTEA)
 * and compatibility combinations across extended payloads, indexes, COPY, and row SMP,
 * keeping standard truncate(...) explicitly rejected with 0A000. */
DO $og_lake_partition_combos_0_63$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.63','0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'file_partition_combinations')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'file_partition_combinations_sql_version') <> '0.63',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.63 requires its reviewed file partition combinations runtime';
    END IF;
END
$og_lake_partition_combos_0_63$;

/* SQL64 (IX1~IX5 & N7-SMP): Extended payload columns (BYTEA/UUID/JSON/NUMERIC)
 * across scalar/ANN indexes and row SMP, plus PQ parallel ANN SMP (dop=2/4,
 * multi-file <= LAKE_SMP_MAX_FILES, unfiltered & general Boolean/IN scalar
 * filter trees) and qualified background index maintenance (IX5). */
DO $og_lake_ix_smp_extended_0_64$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.64','0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'ix_smp_extended')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'ix_smp_extended_sql_version') <> '0.64',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.64 requires its reviewed extended index and PQ SMP runtime';
    END IF;
END
$og_lake_ix_smp_extended_0_64$;
/* SQL65 (N7-STATS): Exact NUMERIC(p,s) canonical min/max bounds across
 * ducklake_table_column_stats and ducklake_file_column_stats, plus exact
 * file-level scalar/UUID/NUMERIC bounds across direct INSERT, flush, and rewrite/merge. */
DO $og_lake_stats_extended_0_65$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.65','0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'stats_extended')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'stats_extended_sql_version') <> '0.65',true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'numeric_minmax_stats')::boolean,false)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'file_column_stats_bounds')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.65 requires its reviewed extended stats runtime';
    END IF;
END
$og_lake_stats_extended_0_65$;

/* SQL66 (N6 / PGL-1): Extended literal defaults across FLOAT4/FLOAT8/DATE/TIMESTAMP/
 * TIMESTAMPTZ/UUID/JSON/NUMERIC(p,s), ADD COLUMN ... NOT NULL DEFAULT <literal>,
 * and cross-session relcache/plan-cache invalidation across options/index/flush/rewrite. */
DO $og_lake_extended_defaults_0_66$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.66','0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'extended_defaults')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'extended_defaults_sql_version') <> '0.66',true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'add_column_not_null_default')::boolean,false)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'relcache_plan_invalidation')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.66 requires its reviewed extended defaults runtime';
    END IF;
END
$og_lake_extended_defaults_0_66$;

/* SQL67 (IX5 / PGL-4): PQ background cancel/cleanup, ANN rescan cache
 * poison/invalidation, round-robin index cursor LRU/reset, autoanalyze outcome
 * telemetry, and EXPLAIN ANALYZE partition-prune/fallback reconciliation. */
DO $og_lake_ix_observability_0_67$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.67','0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'ix_observability')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'ix_obs_sql_version') <> '0.67',true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'pgl4_local_observability')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.67 requires its reviewed index and observability runtime';
    END IF;
END
$og_lake_ix_observability_0_67$;

/* SQL68 (PGL-5): Single-node active reader snapshot pin registry
 * (BOUND_SNAPSHOT, STATEMENT_VIEW, TXN_READ) integrated with snapshot expiry,
 * thread-pool/backend death reap, and active_snapshot_pins() observability. */
CREATE FUNCTION og_lake.active_snapshot_pins()
RETURNS TABLE(
    database_oid oid,
    server_oid oid,
    backend_pid bigint,
    session_id bigint,
    snapshot_id bigint,
    pin_kind text,
    is_thread_pool boolean
)
AS 'MODULE_PATHNAME', 'og_lake_active_snapshot_pins'
LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake.active_snapshot_pins() FROM PUBLIC;

DO $og_lake_snapshot_pin_0_68$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.68','0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'snapshot_pin')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'snapshot_pin_sql_version') <> '0.68',true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'pgl5_snapshot_pin')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.68 requires its reviewed snapshot pin runtime';
    END IF;
END
$og_lake_snapshot_pin_0_68$;

/* SQL69 (N9b): Local physical file and retired index-segment cleanup
 * protected by catalog ExclusiveLock guard, SQL0.68 active snapshot pins,
 * same-xact expiry refusal, conservative GetOldestXmin, and SDK openat2 unlink,
 * plus snapshot expiry scheduling of retired data/delete files and delete_older_than. */
CREATE FUNCTION og_lake.cleanup_old_files(
    catalog_name name,
    older_than timestamptz DEFAULT NULL,
    cleanup_all boolean DEFAULT false,
    dry_run boolean DEFAULT true
)
RETURNS TABLE(
    data_file_id bigint,
    path text,
    schedule_start timestamptz,
    deleted boolean,
    status text
)
AS 'MODULE_PATHNAME', 'og_lake_cleanup_old_files'
LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake.cleanup_old_files(name,timestamptz,boolean,boolean) FROM PUBLIC;

CREATE FUNCTION og_lake.delete_orphaned_files(
    catalog_name name,
    older_than timestamptz DEFAULT NULL,
    cleanup_all boolean DEFAULT false,
    dry_run boolean DEFAULT true
)
RETURNS TABLE(
    path text,
    file_size_bytes bigint,
    modified_at timestamptz,
    deleted boolean,
    status text
)
AS 'MODULE_PATHNAME', 'og_lake_delete_orphaned_files'
LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake.delete_orphaned_files(name,timestamptz,boolean,boolean) FROM PUBLIC;

CREATE FUNCTION og_lake.cleanup_index_segments(
    catalog_name name,
    dry_run boolean DEFAULT true
)
RETURNS TABLE(
    segment_uuid uuid,
    artifact_root_uri text,
    state text,
    deleted boolean,
    status text
)
AS 'MODULE_PATHNAME', 'og_lake_cleanup_index_segments'
LANGUAGE C VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION og_lake.cleanup_index_segments(name,boolean) FROM PUBLIC;

DO $og_lake_physical_cleanup_0_69$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.69','0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'physical_cleanup')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'physical_cleanup_sql_version') <> '0.69',true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'n9b_local_cleanup')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.69 requires its reviewed local physical cleanup runtime';
    END IF;
END
$og_lake_physical_cleanup_0_69$;

/* SQL70 (N6 / OPS1): widening ALTER COLUMN TYPE evolution + operational backup
 * manifest, catalog/index integrity verification/repair, and retention status. */
CREATE FUNCTION og_lake.backup_manifest(catalog_name name)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'og_lake_backup_manifest'
LANGUAGE C VOLATILE NOT FENCED;

CREATE FUNCTION og_lake.verify_catalog_integrity(catalog_name name, repair boolean DEFAULT false)
RETURNS TABLE(object_kind text, object_id text, severity text, status text, detail text)
AS 'MODULE_PATHNAME', 'og_lake_verify_catalog_integrity'
LANGUAGE C VOLATILE NOT FENCED;

CREATE FUNCTION og_lake.retention_status(catalog_name name)
RETURNS TABLE(
    catalog_name text,
    head_snapshot bigint,
    total_snapshots bigint,
    expired_scheduled_files bigint,
    scheduled_bytes bigint,
    active_pins bigint,
    min_pinned_snapshot bigint,
    delete_older_than text,
    oldest_xmin text,
    ready_index_segments bigint,
    retired_index_segments bigint,
    auto_compact text,
    target_file_size text
)
AS 'MODULE_PATHNAME', 'og_lake_retention_status'
LANGUAGE C VOLATILE NOT FENCED;

REVOKE ALL ON FUNCTION og_lake.backup_manifest(name) FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake.verify_catalog_integrity(name, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION og_lake.retention_status(name) FROM PUBLIC;

DO $og_lake_alter_type_ops_0_70$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.70','0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'alter_column_type_evolution')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'alter_type_ops_sql_version') <> '0.70',true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'ops1_backup_integrity_retention')::boolean,false) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.70 requires its reviewed ALTER COLUMN TYPE and OPS1 runtime';
    END IF;
END
$og_lake_alter_type_ops_0_70$;

/* SQL71 (PGL-2 / PGL-6): local JSON / JSONL COPY FROM/TO, og_lake_file_fdw,
 * external schema inference, and external_file_info. */
DO $og_lake_json_format_0_71$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.71','0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'json_format_io')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'json_format_sql_version') <> '0.71',true)
       OR NOT EXISTS (SELECT 1 FROM jsonb_array_elements_text(og_lake.host_status()::jsonb -> 'copy_formats') v WHERE v = 'json')
       OR NOT EXISTS (SELECT 1 FROM jsonb_array_elements_text(og_lake.host_status()::jsonb -> 'external_file_formats') v WHERE v = 'json') THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.71 requires its reviewed JSON/JSONL I/O runtime';
    END IF;
END
$og_lake_json_format_0_71$;

/* SQL72 (N7-VECTOR): SMP + Vectorized VecForeignScan parallel execution,
 * extended vectorized scalar/temporal/partition scans, and per-batch cleanup. */
DO $og_lake_vector_smp_0_72$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.72','0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'vector_smp')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'vector_smp_sql_version') <> '0.72',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.72 requires its reviewed SMP vectorized scan runtime';
    END IF;
END
$og_lake_vector_smp_0_72$;

/* SQL73 (PGL-3): truncate(N) partition transform across INT2/INT4/INT8/TEXT/BYTEA. */
DO $og_lake_truncate_partition_0_73$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.73','0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'truncate_partition_supported')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'truncate_partition_sql_version') <> '0.73',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.73 requires its reviewed truncate(N) partition runtime';
    END IF;
END
$og_lake_truncate_partition_0_73$;

/* SQL74 (PGL-0 / IX5-N7): Expanded native pg_partition (RANGE/LIST/HASH, multi-leaf up to 64,
 * extended partition key & business column types) and high-dim Vamana+PQ build/recall/cache/cost. */
DO $og_lake_native_partition_expanded_0_74$
BEGIN
    IF COALESCE((og_lake.host_status()::jsonb ->> 'module_version') NOT IN ('0.74'),true)
       OR NOT COALESCE((og_lake.host_status()::jsonb ->> 'native_partition_expanded')::boolean,false)
       OR COALESCE((og_lake.host_status()::jsonb ->> 'native_partition_expanded_sql_version') <> '0.74',true) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='SQL0.74 requires its reviewed expanded native partition and DiskANN/PQ runtime';
    END IF;
END
$og_lake_native_partition_expanded_0_74$;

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
