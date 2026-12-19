/* Optional single-node GV layout. Install after og_lake 0.75. */
\echo Use "CREATE EXTENSION og_lake_gv" to load this file. \quit

CREATE SCHEMA lake_catalog;
REVOKE ALL ON SCHEMA lake_catalog FROM PUBLIC;

CREATE TABLE lake_catalog.namespace (
    id serial PRIMARY KEY,
    parent_id int,
    namespace text NOT NULL UNIQUE,
    schema_name text,
    properties jsonb
);

-- Native lookups of table_info and gv_binding use heap tuples and B-trees
-- even if the database's ordinary-table default is UStore.
CREATE TABLE lake_catalog.table_info (
    id bigserial PRIMARY KEY,
    namespace text NOT NULL,
    table_name text NOT NULL,
    table_uuid text NOT NULL UNIQUE,
    format_version int NOT NULL,
    location text NOT NULL,
    metadata_location text,
    previous_metadata_location text,
    current_schema_id bigint NOT NULL,
    current_snapshot_id bigint NOT NULL,
    default_spec_id bigint NOT NULL,
    last_updated_ms bigint NOT NULL,
    read_only boolean NOT NULL DEFAULT false,
    UNIQUE (namespace, table_name)
) WITH (storage_type=astore);

CREATE TABLE lake_catalog.schema (
    table_id bigint NOT NULL,
    schema_id bigint NOT NULL,
    identifier_field_ids int[],
    PRIMARY KEY (table_id, schema_id)
);

CREATE TABLE lake_catalog.schema_field (
    table_id bigint NOT NULL,
    schema_id bigint NOT NULL,
    attribute_id int NOT NULL,
    attribute_name text NOT NULL,
    attribute_required boolean NOT NULL,
    attribute_type text NOT NULL,
    attribute_doc text,
    attribute_initial_default text,
    attribute_write_default text,
    parent_attribute_id bigint,
    pg_type text NOT NULL,
    pg_modifier text,
    gs_type regtype,
    gs_typemod int,
    PRIMARY KEY (table_id, schema_id, attribute_id)
);

CREATE TABLE lake_catalog.column_attributes (
    id bigserial PRIMARY KEY,
    namespace text NOT NULL,
    table_name text NOT NULL,
    table_uuid text NOT NULL,
    column_name text NOT NULL,
    iceberg_type text NOT NULL,
    pg_type text NOT NULL,
    pg_modifier text,
    is_not_null boolean NOT NULL,
    attribute_write_default text,
    begin_snapshot_id bigint NOT NULL,
    UNIQUE (table_uuid, column_name, begin_snapshot_id)
);

CREATE TABLE lake_catalog.snapshot (
    table_id bigint NOT NULL,
    snapshot_id bigint NOT NULL,
    timestamp_ms bigint NOT NULL,
    schema_id bigint NOT NULL,
    parent_snapshot_id bigint,
    sequence_number bigint NOT NULL,
    manifest_list text,
    summary jsonb,
    PRIMARY KEY (table_id, snapshot_id)
);

CREATE TABLE lake_catalog.datafile (
    table_name text NOT NULL,
    table_uuid text NOT NULL,
    snapshot_id bigint NOT NULL,
    file_path text NOT NULL,
    spec_id bigint,
    record_count bigint NOT NULL CHECK (record_count >= 0),
    file_size_in_bytes bigint NOT NULL CHECK (file_size_in_bytes >= 0),
    first_row_id bigint,
    partition_values text[],
    manifest_path text,
    PRIMARY KEY (table_uuid, snapshot_id, file_path)
) WITH (storage_type=astore);

CREATE TABLE lake_catalog.table_flush_sequence (
    namespace text NOT NULL,
    table_name text NOT NULL,
    current_suffix_n bigint NOT NULL,
    next_row_id bigint NOT NULL,
    current_snapshot_id bigint NOT NULL,
    last_flush_at timestamptz,
    PRIMARY KEY (namespace, table_name)
) WITH (storage_type=astore);

CREATE TABLE lake_catalog.lake_table_status (
    namespace text NOT NULL,
    tablename text NOT NULL,
    metadata_location text,
    created_at timestamptz NOT NULL DEFAULT current_timestamp,
    is_deleted boolean NOT NULL DEFAULT false,
    owner text NOT NULL,
    PRIMARY KEY (namespace, tablename)
) WITH (storage_type=astore);

CREATE TABLE lake_catalog._file_staging (
    table_name text NOT NULL,
    namespace text NOT NULL,
    file_path text NOT NULL,
    status int NOT NULL CHECK (status IN (0, 1)),
    PRIMARY KEY (namespace, table_name, file_path)
) WITH (storage_type=astore);

CREATE TABLE lake_catalog._row_range_facts (
    ns text NOT NULL,
    table_name text NOT NULL,
    first_row_id bigint NOT NULL,
    begin_snapshot bigint NOT NULL,
    row_upper bigint NOT NULL,
    file_path text NOT NULL,
    row_offset bigint NOT NULL DEFAULT 0,
    end_snapshot bigint,
    has_physical_row_id boolean NOT NULL,
    PRIMARY KEY (ns, table_name, first_row_id, begin_snapshot),
    CHECK (first_row_id >= 0 AND first_row_id < row_upper AND row_offset >= 0),
    CHECK (end_snapshot IS NULL OR end_snapshot > begin_snapshot)
);

CREATE TABLE lake_catalog.flush_jobs (
    id bigserial PRIMARY KEY,
    table_name text NOT NULL,
    flush_table text NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    retry_count int NOT NULL DEFAULT 0,
    created_at timestamp NOT NULL DEFAULT current_timestamp,
    started_at timestamp,
    finished_at timestamp,
    error_msg text,
    flush_sequence bigint NOT NULL
);

CREATE TABLE lake_catalog.flush_state (
    table_name text NOT NULL,
    namespace text NOT NULL,
    flush_status text NOT NULL DEFAULT 'idle',
    job_id bigint,
    stage text,
    stage_seq int NOT NULL DEFAULT 0,
    stage_detail jsonb,
    retry_count int NOT NULL DEFAULT 0,
    started_at timestamptz,
    updated_at timestamp NOT NULL DEFAULT current_timestamp,
    parquet_file text,
    delta_rows bigint NOT NULL DEFAULT 0,
    snapshot_id bigint,
    PRIMARY KEY (namespace, table_name)
);

CREATE TABLE lake_catalog.table_properties (
    namespace text NOT NULL,
    table_name text NOT NULL,
    properties jsonb NOT NULL,
    PRIMARY KEY (namespace, table_name)
);

CREATE TABLE lake_catalog.file_cache (
    id bigserial PRIMARY KEY,
    table_id bigint NOT NULL,
    table_name text NOT NULL,
    table_path text NOT NULL,
    file_path text NOT NULL,
    granularity text
);
CREATE INDEX gv_file_cache_table_idx ON lake_catalog.file_cache(table_id);

CREATE TABLE lake_catalog.partition_spec (
    table_id bigint NOT NULL,
    spec_id bigint NOT NULL,
    PRIMARY KEY (table_id, spec_id)
);

CREATE TABLE lake_catalog.partition_field (
    table_id bigint NOT NULL,
    spec_id bigint NOT NULL,
    field_id int NOT NULL,
    source_id int NOT NULL,
    field_name text NOT NULL,
    transform text NOT NULL,
    PRIMARY KEY (table_id, spec_id, field_id)
);

CREATE TABLE lake_catalog.partition (
    table_id bigint NOT NULL,
    partition_id bigint NOT NULL,
    partition_name text,
    partition_values text[],
    spec_id bigint NOT NULL,
    snapshot_id bigint NOT NULL,
    PRIMARY KEY (table_id, snapshot_id, spec_id, partition_id)
);

-- Use relation identities for execution. Do not infer membership from suffixes.
CREATE TABLE og_lake_internal.gv_binding (
    host_oid oid PRIMARY KEY,
    table_id bigint NOT NULL UNIQUE REFERENCES lake_catalog.table_info(id),
    active_oid oid NOT NULL,
    delete_oid oid NOT NULL,
    frozen_oid oid,
    frozen_delete_oid oid,
    snap_oid oid NOT NULL,
    sequence_oid oid NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    candidate_oid oid,
    CHECK ((frozen_oid IS NULL) = (frozen_delete_oid IS NULL)),
    CHECK (candidate_oid IS NULL OR frozen_oid IS NOT NULL)
) WITH (storage_type=astore);

REVOKE ALL ON ALL TABLES IN SCHEMA lake_catalog FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA lake_catalog FROM PUBLIC;
REVOKE ALL ON og_lake_internal.gv_binding FROM PUBLIC;

CREATE FUNCTION lake_catalog.lock_host(regclass) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_gv_lock_host' LANGUAGE C STRICT VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION lake_catalog.lock_host(regclass) FROM PUBLIC;

-- Administration runs as the caller. Only the extension administrator can
-- register a host or create its storage. A view or a name match is insufficient.
CREATE FUNCTION lake_catalog.require_gv_admin(p_host regclass) RETURNS void
LANGUAGE plpgsql STRICT VOLATILE SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $gv$
DECLARE
    v_admin oid;
BEGIN
    SELECT r.oid INTO v_admin
      FROM pg_catalog.pg_extension AS e
      JOIN pg_catalog.pg_roles AS r ON r.oid = e.extowner
     WHERE e.extname = 'og_lake_gv' AND r.rolname = current_user
       AND (r.rolsuper OR r.rolsystemadmin);
    IF v_admin IS NULL THEN
        RAISE EXCEPTION 'GV storage requires the extension administrator' USING ERRCODE = '42501';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_extension
                    WHERE extname = 'og_lake' AND extversion = '0.75') THEN
        RAISE EXCEPTION 'GV storage requires og_lake 0.75' USING ERRCODE = '0A000';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_class AS c
        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace AND n.nspowner = v_admin
        JOIN pg_catalog.pg_foreign_table AS f ON f.ftrelid = c.oid
        JOIN pg_catalog.pg_foreign_server AS s ON s.oid = f.ftserver
        JOIN pg_catalog.pg_foreign_data_wrapper AS w ON w.oid = s.srvfdw
        JOIN og_lake_internal.relation_binding AS r ON r.relation_oid = c.oid
        JOIN og_lake_internal.table_binding AS b ON b.binding_id = r.binding_id AND b.server_oid = f.ftserver
        JOIN og_lake_internal.catalog_binding AS cb ON cb.server_oid = b.server_oid
        WHERE c.oid = p_host::oid AND c.relkind = 'f' AND c.relpersistence = 'p'
          AND c.relowner = v_admin AND w.fdwname = 'og_lake_fdw'
          AND 'binding_mode=gv' = ANY (f.ftoptions)
          AND b.state = 'active' AND b.object_kind = 'relation' AND NOT b.read_only AND NOT cb.read_only
    ) THEN
        RAISE EXCEPTION 'expected a committed writable GV host and schema owned by the administrator'
            USING ERRCODE = '42809';
    END IF;
END;
$gv$;

-- Always quote both components from pg_class. The generated name must fit
-- intact even if another object already occupies a truncated prefix.
CREATE FUNCTION lake_catalog.object_name(p_host regclass, p_suffix text) RETURNS text
LANGUAGE plpgsql STRICT STABLE SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $gv$
DECLARE
    v_schema text;
    v_name text;
BEGIN
    SELECT n.nspname::text, c.relname::text || p_suffix INTO STRICT v_schema, v_name
      FROM pg_catalog.pg_class AS c JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
     WHERE c.oid = p_host::oid;
    IF octet_length(v_name) > current_setting('max_identifier_length')::int THEN
        RAISE EXCEPTION 'generated GV object name is too long' USING ERRCODE = '42622';
    END IF;
    RETURN quote_ident(v_schema) || '.' || quote_ident(v_name);
END;
$gv$;

-- Defaults are evaluated at the business host. Keep the physical column
-- order, typmods and nullability, with the hidden row_id in the last slot.
CREATE FUNCTION lake_catalog.payload_columns(p_host regclass) RETURNS text
LANGUAGE plpgsql STRICT STABLE SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $gv$
DECLARE
    v_cols text;
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_attribute AS a
                WHERE a.attrelid = p_host::oid AND a.attnum > 0
                  AND (a.attisdropped OR lower(a.attname::text) IN
                      ('row_id','_row_id','_last_updated_sequence_number','_file','_pos','_deleted','_spec_id'))) THEN
        RAISE EXCEPTION 'GV host contains a reserved or dropped column' USING ERRCODE = '0A000';
    END IF;
    SELECT string_agg(quote_ident(a.attname::text) || ' ' ||
                      pg_catalog.format_type(a.atttypid, a.atttypmod) ||
                      CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE ' ' END,
                      ', ' ORDER BY a.attnum)
      INTO v_cols FROM pg_catalog.pg_attribute AS a
     WHERE a.attrelid = p_host::oid AND a.attnum > 0;
    IF v_cols IS NULL THEN
        RAISE EXCEPTION 'GV host has no payload columns' USING ERRCODE = '0A000';
    END IF;
    RETURN v_cols || ', row_id bigint NOT NULL';
END;
$gv$;

-- REVOKE PUBLIC alone cannot neutralize a user's ALTER DEFAULT PRIVILEGES.
-- Roll the object creation back if another role received a grant.
CREATE FUNCTION lake_catalog.private_oid(p_name text) RETURNS oid
LANGUAGE plpgsql STRICT VOLATILE SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $gv$
DECLARE
    v_rel oid;
BEGIN
    v_rel := p_name::regclass::oid;
    IF EXISTS (SELECT 1 FROM
                  (SELECT c.relowner, (aclexplode(c.relacl)).grantee AS grantee
                     FROM pg_catalog.pg_class AS c WHERE c.oid = v_rel) AS grants
                WHERE grants.grantee <> grants.relowner) THEN
        RAISE EXCEPTION 'GV storage has non-owner grants' USING ERRCODE = '42501';
    END IF;
    RETURN v_rel;
END;
$gv$;

CREATE FUNCTION lake_catalog.make_delta(p_host regclass, p_generation bigint) RETURNS oid[]
LANGUAGE plpgsql STRICT VOLATILE SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $gv$
DECLARE
    v_active text;
    v_deletes text;
BEGIN
    PERFORM lake_catalog.require_gv_admin(p_host);
    IF p_generation <= 0 THEN
        RAISE EXCEPTION 'invalid GV generation' USING ERRCODE = '22023';
    END IF;
    v_active := lake_catalog.object_name(p_host, '_dt' || p_generation::text);
    v_deletes := lake_catalog.object_name(p_host, '_del' || p_generation::text);
    EXECUTE 'CREATE TABLE ' || v_active || ' (' || lake_catalog.payload_columns(p_host) ||
            ', PRIMARY KEY (row_id)) WITH (storage_type=astore)';
    EXECUTE 'CREATE TABLE ' || v_deletes || ' (row_id bigint PRIMARY KEY) WITH (storage_type=astore)';
    EXECUTE 'REVOKE ALL ON ' || v_active || ', ' || v_deletes || ' FROM PUBLIC';
    RETURN ARRAY[lake_catalog.private_oid(v_active), lake_catalog.private_oid(v_deletes)];
END;
$gv$;

CREATE FUNCTION lake_catalog.make_snap(p_host regclass, p_generation bigint) RETURNS oid
LANGUAGE plpgsql STRICT VOLATILE SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $gv$
DECLARE
    v_snap text;
    v_server text;
BEGIN
    PERFORM lake_catalog.require_gv_admin(p_host);
    IF p_generation <= 0 THEN
        RAISE EXCEPTION 'invalid GV generation' USING ERRCODE = '22023';
    END IF;
    v_snap := lake_catalog.object_name(p_host, '_snap' || p_generation::text);
    SELECT s.srvname::text INTO STRICT v_server
      FROM pg_catalog.pg_foreign_table AS f
      JOIN pg_catalog.pg_foreign_server AS s ON s.oid = f.ftserver WHERE f.ftrelid = p_host::oid;
    EXECUTE 'CREATE FOREIGN TABLE ' || v_snap || ' (' || lake_catalog.payload_columns(p_host) ||
            ') SERVER ' || quote_ident(v_server) || ' OPTIONS (binding_mode ''create'', lake_schema ''main'')';
    EXECUTE 'REVOKE ALL ON ' || v_snap || ' FROM PUBLIC';
    RETURN lake_catalog.private_oid(v_snap);
END;
$gv$;

-- A GV host gets all its storage and its first published generation in one
-- transaction. The caller must have committed CREATE FOREIGN TABLE first.
CREATE FUNCTION lake_catalog.register_table(p_host regclass) RETURNS void
LANGUAGE plpgsql STRICT VOLATILE SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $gv$
DECLARE
    v_ns text;
    v_name text;
    v_uuid text;
    v_root text;
    v_id bigint;
    v_ms bigint;
    v_seq_name text;
    v_sequence oid;
    v_pair oid[];
    v_snap oid;
BEGIN
    PERFORM lake_catalog.require_gv_admin(p_host);
    PERFORM lake_catalog.lock_host(p_host);
    PERFORM lake_catalog.require_gv_admin(p_host);
    IF EXISTS (SELECT 1 FROM og_lake_internal.gv_binding WHERE host_oid = p_host::oid) THEN
        RAISE EXCEPTION 'GV host is already registered' USING ERRCODE = '42710';
    END IF;

    SELECT n.nspname::text, c.relname::text, t.table_uuid::text, cb.data_root
      INTO STRICT v_ns, v_name, v_uuid, v_root
      FROM pg_catalog.pg_class AS c
      JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
      JOIN og_lake_internal.relation_binding AS r ON r.relation_oid = c.oid
      JOIN og_lake_internal.table_binding AS t ON t.binding_id = r.binding_id
      JOIN og_lake_internal.catalog_binding AS cb ON cb.server_oid = t.server_oid
     WHERE c.oid = p_host::oid;
    IF v_ns IN ('og_lake', 'og_lake_internal', 'lake_catalog', 'information_schema')
       OR v_ns ~ '^pg_' OR position('/' IN v_ns) > 0 OR position('/' IN v_name) > 0 THEN
        RAISE EXCEPTION 'unsupported GV namespace or table name' USING ERRCODE = '0A000';
    END IF;

    v_pair := lake_catalog.make_delta(p_host, 1);
    v_seq_name := lake_catalog.object_name(p_host, '_row_id_seq');
    EXECUTE 'CREATE SEQUENCE ' || v_seq_name || ' MINVALUE 0 START WITH 0 CACHE 1 NO CYCLE';
    EXECUTE 'REVOKE ALL ON SEQUENCE ' || v_seq_name || ' FROM PUBLIC';
    v_sequence := lake_catalog.private_oid(v_seq_name);
    v_snap := lake_catalog.make_snap(p_host, 1);

    IF NOT EXISTS (SELECT 1 FROM lake_catalog.namespace WHERE namespace = v_ns) THEN
        LOCK TABLE lake_catalog.namespace IN SHARE ROW EXCLUSIVE MODE;
        INSERT INTO lake_catalog.namespace (namespace, schema_name)
            SELECT v_ns, v_ns WHERE NOT EXISTS (SELECT 1 FROM lake_catalog.namespace WHERE namespace = v_ns);
    END IF;
    v_ms := floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint;
    INSERT INTO lake_catalog.table_info
        (namespace, table_name, table_uuid, format_version, location, current_schema_id,
         current_snapshot_id, default_spec_id, last_updated_ms)
        VALUES (v_ns, v_name, v_uuid, 3, v_root, 1, 1, 0, v_ms) RETURNING id INTO v_id;
    INSERT INTO lake_catalog.table_properties (namespace, table_name, properties)
        VALUES (v_ns, v_name, '{}'::jsonb);
    INSERT INTO lake_catalog.partition_spec (table_id, spec_id) VALUES (v_id, 0);
    INSERT INTO lake_catalog.schema (table_id, schema_id) VALUES (v_id, 1);
    INSERT INTO lake_catalog.schema_field
        (table_id, schema_id, attribute_id, attribute_name, attribute_required, attribute_type,
         attribute_doc, attribute_initial_default, attribute_write_default, pg_type, pg_modifier, gs_type, gs_typemod)
        SELECT v_id, 1, a.attnum::int, a.attname::text, a.attnotnull,
               CASE t.typname::text
                   WHEN 'int2' THEN 'int' WHEN 'int4' THEN 'int' WHEN 'int8' THEN 'long'
                   WHEN 'float4' THEN 'float' WHEN 'float8' THEN 'double' WHEN 'bool' THEN 'boolean'
                   WHEN 'varchar' THEN 'string' WHEN 'bpchar' THEN 'string' WHEN 'text' THEN 'string'
                   WHEN 'bytea' THEN 'binary'
                   WHEN 'numeric' THEN replace(format_type(a.atttypid, a.atttypmod), 'numeric', 'decimal')
                   ELSE t.typname::text
               END,
               col_description(a.attrelid, a.attnum), pg_get_expr(d.adbin, d.adrelid),
               pg_get_expr(d.adbin, d.adrelid), t.typname::text, a.atttypmod::text, a.atttypid::regtype, a.atttypmod
          FROM pg_catalog.pg_attribute AS a
          JOIN pg_catalog.pg_type AS t ON t.oid = a.atttypid
          LEFT JOIN pg_catalog.pg_attrdef AS d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
         WHERE a.attrelid = p_host::oid AND a.attnum > 0;
    INSERT INTO lake_catalog.column_attributes
        (namespace, table_name, table_uuid, column_name, iceberg_type, pg_type, pg_modifier,
         is_not_null, attribute_write_default, begin_snapshot_id)
        SELECT v_ns, v_name, v_uuid, attribute_name, attribute_type, pg_type, pg_modifier,
               attribute_required, attribute_write_default, 1
          FROM lake_catalog.schema_field WHERE table_id = v_id AND schema_id = 1 ORDER BY attribute_id;
    INSERT INTO lake_catalog.snapshot
        (table_id, snapshot_id, timestamp_ms, schema_id, sequence_number, summary)
        VALUES (v_id, 1, v_ms, 1, 1, json_build_object('relation_oid', v_snap::bigint, 'rows', 0)::text::jsonb);
    INSERT INTO lake_catalog.lake_table_status (namespace, tablename, owner)
        VALUES (v_ns, v_name, current_user);
    INSERT INTO lake_catalog.table_flush_sequence
        (namespace, table_name, current_suffix_n, next_row_id, current_snapshot_id)
        VALUES (v_ns, v_name, 1, 0, 1);
    INSERT INTO lake_catalog.flush_state (namespace, table_name, snapshot_id) VALUES (v_ns, v_name, 1);
    INSERT INTO og_lake_internal.gv_binding
        (host_oid, table_id, active_oid, delete_oid, snap_oid, sequence_oid, generation)
        VALUES (p_host::oid, v_id, v_pair[1], v_pair[2], v_snap, v_sequence, 1);
END;
$gv$;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA lake_catalog FROM PUBLIC;
/* GV freeze and snapshot publication. Each public step commits separately.
 * The current snapshot and the frozen delta stay readable during compaction.
 * Failure in any step rolls back both its data changes and its stage marker.
 * The candidate is a native, nonpartitioned og_lake table. It has a real
 * row_id column (the GV identifier) in addition to private native locators.
 */

-- Resolve a previously bound object, never a replacement with the same name.
CREATE FUNCTION lake_catalog.generation_object(
    p_host regclass, p_child oid, p_suffix text, p_kind text
) RETURNS text LANGUAGE plpgsql VOLATILE SECURITY INVOKER
SET search_path = pg_catalog, pg_temp AS $gv_object$
DECLARE
    v_name text;
BEGIN
    SELECT format('%I.%I', n.nspname, c.relname) INTO v_name
      FROM pg_class h JOIN pg_namespace n ON n.oid=h.relnamespace
           JOIN pg_class c ON c.relnamespace=h.relnamespace
     WHERE h.oid=p_host AND c.oid=p_child AND c.relowner=h.relowner
       AND (c.relkind::text=p_kind OR (p_kind='S' AND c.relkind='z'))
       AND c.relname::text=h.relname::text || p_suffix;
    IF v_name IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV generation object does not match its binding';
    END IF;
    RETURN v_name;
END;
$gv_object$;
REVOKE ALL ON FUNCTION lake_catalog.generation_object(regclass,oid,text,text) FROM PUBLIC;

CREATE FUNCTION lake_catalog.freeze(p_host regclass) RETURNS regclass
LANGUAGE plpgsql VOLATILE STRICT SECURITY INVOKER
SET search_path = pg_catalog, pg_temp AS $gv_freeze$
DECLARE
    v record;
    v_gen bigint;
    v_pair oid[];
    v_candidate oid;
    v_job bigint;
BEGIN
    PERFORM lake_catalog.require_gv_admin(p_host);
    PERFORM lake_catalog.lock_host(p_host);
    BEGIN
        SELECT b.*, t.namespace AS ns, t.table_name AS tbl INTO v
          FROM og_lake_internal.gv_binding b JOIN lake_catalog.table_info t ON t.id=b.table_id
         WHERE b.host_oid=p_host AND b.frozen_oid IS NULL AND b.candidate_oid IS NULL
           AND NOT t.read_only AND t.current_snapshot_id=b.generation;
    EXCEPTION WHEN NO_DATA_FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV freeze requires an idle writable generation';
    END;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV freeze requires an idle writable generation';
    END IF;
    PERFORM lake_catalog.generation_object(p_host,v.active_oid,'_dt'||v.generation,'r');
    PERFORM lake_catalog.generation_object(p_host,v.delete_oid,'_del'||v.generation,'r');
    PERFORM lake_catalog.generation_object(p_host,v.snap_oid,'_snap'||v.generation,'f');
    IF EXISTS (SELECT 1 FROM lake_catalog._file_staging
                WHERE namespace=v.ns AND table_name=v.tbl) THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV freeze cannot include a pending file import';
    END IF;

    v_gen := v.generation+1;
    v_pair := lake_catalog.make_delta(p_host,v_gen);
    v_candidate := lake_catalog.make_snap(p_host,v_gen);
    INSERT INTO lake_catalog.flush_jobs(table_name,flush_table,status,started_at,flush_sequence)
         VALUES(v.ns||'/'||v.tbl,v.tbl||'_snap'||v_gen,'running',clock_timestamp(),v_gen)
      RETURNING id INTO v_job;
    UPDATE lake_catalog.flush_state
       SET flush_status='running', job_id=v_job, stage='freeze', stage_seq=1,
           started_at=clock_timestamp(), updated_at=clock_timestamp(),
           retry_count=0, delta_rows=0, stage_detail=NULL, parquet_file=NULL
     WHERE namespace=v.ns AND table_name=v.tbl AND flush_status='idle' AND snapshot_id=v.generation;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV freeze state is stale';
    END IF;
    UPDATE lake_catalog.table_flush_sequence SET current_suffix_n=v_gen
     WHERE namespace=v.ns AND table_name=v.tbl AND current_suffix_n=v.generation
       AND current_snapshot_id=v.generation;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV freeze sequence is stale';
    END IF;
    UPDATE og_lake_internal.gv_binding
       SET frozen_oid=v.active_oid, frozen_delete_oid=v.delete_oid,
           active_oid=v_pair[1], delete_oid=v_pair[2], generation=v_gen, candidate_oid=v_candidate
     WHERE host_oid=p_host AND generation=v.generation AND frozen_oid IS NULL;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV freeze binding is stale';
    END IF;
    RETURN v_candidate::regclass;
END;
$gv_freeze$;
REVOKE ALL ON FUNCTION lake_catalog.freeze(regclass) FROM PUBLIC;

CREATE FUNCTION lake_catalog.prepare_publish(regclass) RETURNS void
AS 'MODULE_PATHNAME', 'og_lake_gv_prepare_publish' LANGUAGE C STRICT VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION lake_catalog.prepare_publish(regclass) FROM PUBLIC;

-- Build a single sorted candidate from the immutable inputs only. Changes made
-- after freeze belong to the new active generation, including its deletions.
-- An optional positive limit bounds each transaction. Return -1 when a
-- further committed step is needed, otherwise return the total row count.
CREATE FUNCTION lake_catalog.compact(p_host regclass, p_limit int DEFAULT 0) RETURNS bigint
LANGUAGE plpgsql VOLATILE STRICT SECURITY INVOKER
SET search_path = pg_catalog, pg_temp SET query_dop = 1 AS $gv_compact$
DECLARE
    v record;
    v_dt text;
    v_del text;
    v_snap text;
    v_candidate text;
    v_count bigint;
    v_delta bigint;
    v_after bigint;
    v_before bigint;
    v_previous bigint;
    v_more boolean;
    v_limit text;
BEGIN
    PERFORM lake_catalog.require_gv_admin(p_host);
    IF p_limit < 0 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='GV compact limit must be nonnegative';
    END IF;
    -- Serialize compaction and publication, but permit ordinary host DML.
    PERFORM lake_catalog.prepare_publish(p_host);
    BEGIN
        SELECT b.*, t.namespace AS ns, t.table_name AS tbl, s.stage,
               (s.stage_detail->>'rows')::bigint AS copied, s.delta_rows INTO v
          FROM og_lake_internal.gv_binding b JOIN lake_catalog.table_info t ON t.id=b.table_id
               JOIN lake_catalog.flush_state s ON s.namespace=t.namespace AND s.table_name=t.table_name
         WHERE b.host_oid=p_host AND b.frozen_oid IS NOT NULL AND b.candidate_oid IS NOT NULL
           AND t.current_snapshot_id=b.generation-1 AND NOT t.read_only
           AND s.snapshot_id=t.current_snapshot_id AND s.flush_status='running'
           AND s.stage IN ('freeze','partial');
    EXCEPTION WHEN NO_DATA_FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV compact requires a frozen generation';
    END;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV compact requires a frozen generation';
    END IF;
    v_dt := lake_catalog.generation_object(p_host,v.frozen_oid,'_dt'||(v.generation-1),'r');
    v_del := lake_catalog.generation_object(p_host,v.frozen_delete_oid,'_del'||(v.generation-1),'r');
    v_snap := lake_catalog.generation_object(p_host,v.snap_oid,'_snap'||(v.generation-1),'f');
    v_candidate := lake_catalog.generation_object(p_host,v.candidate_oid,'_snap'||v.generation,'f');
    -- The candidate and this progress marker commit together. Re-read its
    -- greatest physical id before resuming; deletes and aborted sequences
    -- can leave gaps, so the row count is not a valid resume key.
    EXECUTE format('SELECT count(*),coalesce(max(row_id),-1) FROM %s',v_candidate)
        INTO v_before,v_after;
    v_previous := CASE WHEN v.stage='freeze' THEN 0 ELSE v.copied END;
    IF v_before IS DISTINCT FROM v_previous THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV candidate differs from saved progress';
    END IF;
    IF v.stage='freeze' THEN
        EXECUTE format('SELECT count(*) FROM %s',v_dt) INTO v_delta;
    ELSE
        v_delta := v.delta_rows;
    END IF;
    v_limit := CASE WHEN p_limit>0 THEN ' LIMIT '||p_limit ELSE ' ' END;
    EXECUTE format('INSERT INTO %s SELECT * FROM (
                     SELECT s.* FROM %s s WHERE s.row_id>%s
                         AND NOT EXISTS (SELECT 1 FROM %s d WHERE s.row_id=d.row_id)
                     UNION ALL SELECT * FROM %s WHERE row_id>%s
                   ) AS frozen_rows ORDER BY row_id%s',v_candidate,v_snap,v_after,v_del,v_dt,v_after,v_limit);
    GET DIAGNOSTICS v_count = ROW_COUNT;
    v_more := p_limit>0 AND v_count=p_limit;
    v_count := v_before+v_count;
    UPDATE lake_catalog.flush_state
       SET delta_rows=v_delta, stage_detail=json_build_object('rows',v_count)::text::jsonb,
           stage=CASE WHEN v_more THEN 'partial' ELSE 'compact' END, stage_seq=2,
           updated_at=clock_timestamp()
     WHERE namespace=v.ns AND table_name=v.tbl AND flush_status='running'
       AND stage=v.stage AND snapshot_id=v.generation-1;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV compact stage changed';
    END IF;
    RETURN CASE WHEN v_more THEN -1 ELSE v_count END;
END;
$gv_compact$;
REVOKE ALL ON FUNCTION lake_catalog.compact(regclass,int) FROM PUBLIC;

-- Derive each run from the actual file identity and zero-based physical
-- position. A single file can contain many disjoint intervals of GV row_id.
CREATE FUNCTION lake_catalog.candidate_ranges(regclass)
RETURNS TABLE(file_id bigint, file_path text, first_row_id bigint, row_upper bigint,
              row_offset bigint, record_count bigint, file_bytes bigint)
AS 'MODULE_PATHNAME', 'og_lake_gv_ranges' LANGUAGE C STRICT VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION lake_catalog.candidate_ranges(regclass) FROM PUBLIC;

-- Run after compact and all bounded og_lake.flush(candidate) calls commit.
-- Take locks in the same order as freeze. Keep the old generation visible
-- until all file positions, catalog changes and binding changes commit.
CREATE FUNCTION lake_catalog.publish(p_host regclass) RETURNS bigint
LANGUAGE plpgsql VOLATILE STRICT SECURITY INVOKER
SET search_path = pg_catalog, pg_temp SET query_dop = 1 AS $gv_publish$
DECLARE
    v record;
    v_candidate text;
    v_dt text;
    v_del text;
    v_seq text;
    v_next bigint;
    v_files bigint;
    v_deletes bigint;
    v_path text;
    v_mapped bigint;
    v_count bigint;
    v_overlaps bigint;
    v_ms bigint;
BEGIN
    PERFORM lake_catalog.require_gv_admin(p_host);
    PERFORM lake_catalog.prepare_publish(p_host);
    BEGIN
        SELECT b.*, t.namespace AS ns, t.table_name AS tbl, t.table_uuid, t.default_spec_id,
               t.current_schema_id, s.job_id, (s.stage_detail->>'rows')::bigint AS expected
          INTO v
          FROM og_lake_internal.gv_binding b JOIN lake_catalog.table_info t ON t.id=b.table_id
               JOIN lake_catalog.flush_state s ON s.namespace=t.namespace AND s.table_name=t.table_name
         WHERE b.host_oid=p_host AND b.frozen_oid IS NOT NULL AND b.candidate_oid IS NOT NULL
           AND NOT t.read_only AND t.current_snapshot_id=b.generation-1
           AND s.snapshot_id=t.current_snapshot_id AND s.flush_status='running' AND s.stage='compact';
    EXCEPTION WHEN NO_DATA_FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV publish requires a compacted generation';
    END;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV publish requires a compacted generation';
    END IF;

    PERFORM lake_catalog.lock_host(v.candidate_oid::regclass);
    v_candidate := lake_catalog.generation_object(p_host,v.candidate_oid,'_snap'||v.generation,'f');
    v_dt := lake_catalog.generation_object(p_host,v.frozen_oid,'_dt'||(v.generation-1),'r');
    v_del := lake_catalog.generation_object(p_host,v.frozen_delete_oid,'_del'||(v.generation-1),'r');
    SELECT count(*),count(delete_file),CASE WHEN count(*)=1 THEN min(data_file) END
      INTO v_files,v_deletes,v_path FROM og_lake.list_files(v.candidate_oid::regclass);
    IF v.expected IS NULL OR v.expected<0 OR v_deletes<>0
       OR (v.expected=0 AND v_files<>0) OR (v.expected>0 AND v_files=0) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='GV candidate must be fully flushed before publication';
    END IF;

    UPDATE lake_catalog._row_range_facts SET end_snapshot=v.generation
     WHERE ns=v.ns AND table_name=v.tbl AND end_snapshot IS NULL;
    INSERT INTO lake_catalog._row_range_facts
        (ns,table_name,first_row_id,begin_snapshot,row_upper,file_path,row_offset,has_physical_row_id)
        SELECT v.ns,v.tbl,r.first_row_id,v.generation,r.row_upper,r.file_path,r.row_offset,true
          FROM lake_catalog.candidate_ranges(v.candidate_oid::regclass) r;

    -- The primary key rejects equal starts. Also reject overlapping runs,
    -- including runs from different files, without sorting every business row.
    SELECT coalesce(sum(row_upper-first_row_id),0),
           count(CASE WHEN previous_upper>first_row_id THEN 1 END)
      INTO v_count,v_overlaps
      FROM (SELECT first_row_id,row_upper,lag(row_upper) OVER (ORDER BY first_row_id) AS previous_upper
              FROM lake_catalog._row_range_facts
             WHERE ns=v.ns AND table_name=v.tbl AND begin_snapshot=v.generation) ranges;
    IF v_overlaps<>0 OR v_count<>v.expected THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV candidate has inconsistent row identifiers';
    END IF;

    -- The physical first row need not have the smallest identifier.
    INSERT INTO lake_catalog.datafile
        (table_name,table_uuid,snapshot_id,file_path,spec_id,record_count,file_size_in_bytes,first_row_id)
        SELECT v.ns||'/'||v.tbl,v.table_uuid,v.generation,r.file_path,v.default_spec_id,
               sum(r.row_upper-r.first_row_id)::bigint,f.data_file_size_bytes,
               min(CASE WHEN r.row_offset=0 THEN r.first_row_id END)
          FROM lake_catalog._row_range_facts r
               JOIN og_lake.list_files(v.candidate_oid::regclass) f ON f.data_file=r.file_path
         WHERE r.ns=v.ns AND r.table_name=v.tbl AND r.begin_snapshot=v.generation
         GROUP BY r.file_path,f.data_file_size_bytes
        HAVING count(CASE WHEN r.row_offset=0 THEN 1 END)=1;
    GET DIAGNOSTICS v_mapped = ROW_COUNT;
    IF v_mapped<>v_files THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV snapshot file list differs from its physical row ranges';
    END IF;

    -- No file reads under host ACCESS EXCLUSIVE. Only the atomic catalog
    -- switch and removal of the two retired heaps require draining readers.
    PERFORM lake_catalog.lock_host(p_host);
    EXECUTE format('LOCK TABLE %s, %s IN ACCESS EXCLUSIVE MODE',v_dt,v_del);
    IF v_dt::regclass::oid<>v.frozen_oid OR v_del::regclass::oid<>v.frozen_delete_oid THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV frozen tables were replaced';
    END IF;

    v_ms := (extract(epoch FROM clock_timestamp())*1000)::bigint;
    INSERT INTO lake_catalog.snapshot(table_id,snapshot_id,timestamp_ms,schema_id,parent_snapshot_id,
                                      sequence_number,summary)
         VALUES(v.table_id,v.generation,v_ms,v.current_schema_id,v.generation-1,v.generation,
                json_build_object('relation_oid',v.candidate_oid::bigint,'rows',v.expected)::text::jsonb);
    UPDATE lake_catalog.table_info SET current_snapshot_id=v.generation,last_updated_ms=v_ms
     WHERE id=v.table_id AND current_snapshot_id=v.generation-1;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV snapshot parent is stale';
    END IF;

    -- Record the allocator high-water mark, including sequence gaps and
    -- post-freeze inserts. The sequence itself remains the only allocator.
    v_seq := lake_catalog.generation_object(p_host,v.sequence_oid,'_row_id_seq','S');
    EXECUTE format('SELECT CASE WHEN is_called THEN last_value+1 ELSE last_value END FROM %s',v_seq)
       INTO v_next;
    UPDATE lake_catalog.table_flush_sequence
       SET current_snapshot_id=v.generation,next_row_id=v_next,last_flush_at=clock_timestamp()
     WHERE namespace=v.ns AND table_name=v.tbl AND current_suffix_n=v.generation
       AND current_snapshot_id=v.generation-1;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV publication sequence is stale';
    END IF;
    UPDATE og_lake_internal.gv_binding
       SET frozen_oid=NULL,frozen_delete_oid=NULL,snap_oid=v.candidate_oid,candidate_oid=NULL
     WHERE host_oid=p_host AND generation=v.generation AND candidate_oid=v.candidate_oid;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV publication binding is stale';
    END IF;
    UPDATE lake_catalog.flush_jobs SET status='done',finished_at=clock_timestamp()
     WHERE id=v.job_id AND status='running' AND flush_sequence=v.generation;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV publication job is stale';
    END IF;
    UPDATE lake_catalog.flush_state
       SET flush_status='idle',stage='publish',stage_seq=3,parquet_file=v_path,
           snapshot_id=v.generation,updated_at=clock_timestamp()
     WHERE namespace=v.ns AND table_name=v.tbl AND job_id=v.job_id AND stage='compact';
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV publication stage is stale';
    END IF;
    EXECUTE format('DROP TABLE %s, %s RESTRICT',v_dt,v_del);
    RETURN v.generation;
END;
$gv_publish$;
REVOKE ALL ON FUNCTION lake_catalog.publish(regclass) FROM PUBLIC;
