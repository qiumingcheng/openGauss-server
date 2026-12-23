/* Optional local counterpart of the GV view/trigger layout.
 * Management is restricted to the extension owner. Never grant application
 * users direct access to the private views, tables or sequences.
 */
\echo Use "CREATE EXTENSION og_lake_gv_view" to load this file. \quit

-- Inventory only. A missing Formation or SDK setting stays absent instead
-- of accepting a SET with no effect. Show live context and source on GV.
CREATE VIEW lake_catalog.gv_view_settings AS
    SELECT wanted.name, (p.name IS NOT NULL) AS available,
           p.setting, p.boot_val, p.context, p.source
      FROM (VALUES ('enable_native_lake_dml'::text), ('enable_indexscan'), ('enable_seqscan'),
            ('datalake_flush_delta_batch_rows'), ('lake_vector_index_path'), ('lake_scalar_index_path'),
            ('datalake_enable_read_parquet_directly'), ('datalake_enable_formation_vi_parallel'),
            ('datalake_formation_vi_thread_pool_size'), ('gns_probe_ncandidates'),
            ('datalake_enable_infra_async_create_si'), ('datalake_search_limit_once_from_gi'),
            ('datalake_enable_search_profiling')) AS wanted(name)
      LEFT JOIN pg_catalog.pg_settings p ON p.name=wanted.name;
REVOKE ALL ON lake_catalog.gv_view_settings FROM PUBLIC;

-- Diagnostic metadata for testing the GV index contract. Formation owns
-- these records on GV. The local lake engine retains its own index store.
CREATE TABLE lake_catalog.outer_index_info (
    id bigserial PRIMARY KEY,
    namespace text NOT NULL, table_name text NOT NULL, index_name text NOT NULL,
    column_names text NOT NULL, index_paths text,
    index_type text NOT NULL DEFAULT 'vector'
        CHECK (index_type IN ('scalar','scalar_fusion','vector','vector_scalar')),
    storage_config text, index_storage_config text, meta_config text,
    index_config text, vector_index_info_config text, create_mode text,
    index_status text NOT NULL DEFAULT 'creating'
        CHECK (index_status IN ('creating','created','failed','aborting','aborted','dropped')),
    owner text DEFAULT current_user, is_first_build boolean DEFAULT true,
    modify_time timestamptz DEFAULT current_timestamp, wal_id bigint,
    UNIQUE (namespace,table_name,index_name)
);
CREATE TABLE lake_catalog.inner_index_info (
    id bigserial PRIMARY KEY, outer_id bigint NOT NULL REFERENCES lake_catalog.outer_index_info(id),
    table_oid oid NOT NULL, index_oid oid NOT NULL, column_names text NOT NULL,
    index_file_path text, begin_snapshot bigint NOT NULL, end_snapshot bigint,
    created_at timestamptz DEFAULT current_timestamp
);
CREATE TABLE lake_catalog.flush_snapshot_history (
    id bigserial PRIMARY KEY, namespace text, table_name text, suffix_n bigint,
    snapshot_id bigint, created_at timestamptz DEFAULT current_timestamp
);
CREATE TABLE lake_catalog.vector_index_version_map (
    namespace text, table_name text, partition_name text, index_name text, outer_id bigint,
    snapshot_id bigint, index_version bigint, run_ids bigint[], trigger_type text,
    status text, created_at timestamptz DEFAULT current_timestamp,
    UNIQUE(namespace,table_name,index_name,partition_name,snapshot_id,index_version)
);
CREATE TABLE lake_catalog.index_info (
    index_id bigint PRIMARY KEY, namespace text, table_name text,
    metadata_location text, metadata_file_type int DEFAULT 1, index_type int
);

-- A created logical index may still be empty. Only a real, ready pg_index
-- on the current Snap can pass this diagnostic. Local ranges use [begin,end).
-- The local publisher records the generation in sequence_number and the
-- physical Snap in summary.relation_oid. Snapshot IDs are independent.
CREATE VIEW lake_catalog.gv_view_indexes AS
    SELECT o.id AS outer_id, o.namespace, o.table_name, o.index_name, o.index_type, o.column_names,
           o.index_status, i.table_oid, i.index_oid, i.begin_snapshot, i.end_snapshot,
           t.current_snapshot_id, p.metadata_location,
           COALESCE(o.index_status='created' AND a.indisvalid AND a.indisready
             AND (s.summary->>'relation_oid')=i.table_oid::text
             AND c.relname::text=t.table_name||'_snap'||s.sequence_number
             AND c.relkind='f' AND n.nspname::text=t.namespace
             AND t.current_snapshot_id>=i.begin_snapshot
             AND (i.end_snapshot IS NULL OR t.current_snapshot_id<i.end_snapshot), false) AS usable
      FROM lake_catalog.outer_index_info o
      JOIN lake_catalog.table_info t ON t.namespace=o.namespace AND t.table_name=o.table_name
      LEFT JOIN lake_catalog.snapshot s ON s.table_id=t.id AND s.snapshot_id=t.current_snapshot_id
      LEFT JOIN lake_catalog.inner_index_info i ON i.outer_id=o.id
      LEFT JOIN lake_catalog.index_info p ON p.index_id=o.id
          AND p.namespace=o.namespace AND p.table_name=o.table_name
      LEFT JOIN pg_catalog.pg_index a ON a.indrelid=i.table_oid AND a.indexrelid=i.index_oid
      LEFT JOIN pg_catalog.pg_class c ON c.oid=i.table_oid
      LEFT JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace;

-- Local file indexes have UUIDs, not Formation proxy OIDs. Expose their
-- real build status separately. Retain historical mappings after publish,
-- but do not count an earlier snapshot as a usable index of the new one.
CREATE VIEW lake_catalog.gv_view_snapshot_indexes AS
    SELECT t.namespace, t.table_name, i.index_name::text, i.kind AS index_type,
           i.column_name::text, i.relation::oid AS table_oid, i.index_uuid,
           s.snapshot_id, t.current_snapshot_id, i.state AS index_status,
           i.inline_index_ready, i.covered_files, i.uncovered_files,
           (i.usable AND t.current_snapshot_id=s.snapshot_id) AS usable
      FROM lake_catalog.table_info t
      JOIN lake_catalog.snapshot s ON s.table_id=t.id
      JOIN og_lake.index_status i ON i.relation::oid::text=(s.summary->>'relation_oid')
      JOIN pg_catalog.pg_class c ON c.oid=i.relation::oid AND c.relkind='f'
      JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace AND n.nspname::text=t.namespace
     WHERE c.relname::text=t.table_name||'_snap'||s.sequence_number;

CREATE FUNCTION lake_catalog.lake_row_dml_lock_key(text,text,bigint) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp
-- GV reserves the high 32 bits for the qualified table name. Only the
-- lock key wraps. Reads and writes must continue to use the full row ID.
AS $key$ SELECT (pg_catalog.hashtext($1 || '.' || $2)::bigint << 32) | ($3 & 4294967295::bigint) $key$;

CREATE FUNCTION lake_catalog.gv_view_admin(p_ns text) RETURNS oid
LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $admin$
DECLARE
    a oid;
BEGIN
    SELECT x.oid INTO a FROM pg_roles x JOIN pg_namespace n ON n.nspowner=x.oid
       JOIN pg_extension e ON e.extowner=x.oid
       WHERE n.nspname::text=p_ns AND x.rolname=current_user AND e.extname='og_lake_gv_view'
         AND (x.rolsuper OR x.rolsystemadmin) AND p_ns !~ '^pg_'
         AND p_ns NOT IN ('information_schema','lake_catalog','og_lake','og_lake_internal');
    IF a IS NULL THEN
        RAISE EXCEPTION 'GV view management requires the extension and schema owner' USING ERRCODE='42501';
    END IF;
    RETURN a;
END;
$admin$;

-- Resolve the current generation from live catalog state. Maintenance and
-- fallback use the same public identity checks. No implicit search_path lookup.
CREATE FUNCTION lake_catalog.gv_view_state(p_host regclass)
RETURNS TABLE(ns text, tbl text, uid text, tid bigint, ver bigint, gen bigint, snap bigint,
              frozen boolean, blocked boolean, row_floor bigint, inner_name text)
LANGUAGE sql STABLE STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $state$
    SELECT t.namespace,t.table_name,t.table_uuid,t.id,t.current_schema_id,
           g.current_suffix_n,t.current_snapshot_id,f.flush_status='running',t.read_only,g.next_row_id,
           iv.relname::text
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace AND n.nspowner=c.relowner
      JOIN pg_roles r ON r.oid=c.relowner AND r.rolname=current_user
      JOIN pg_extension e ON e.extowner=c.relowner AND e.extname='og_lake_gv_view'
      JOIN lake_catalog.table_info t ON t.namespace=n.nspname::text AND t.table_name=c.relname::text
      JOIN pg_class iv ON iv.relnamespace=c.relnamespace AND iv.relowner=c.relowner AND iv.relkind='v'
          AND iv.relname=CASE WHEN EXISTS
              (SELECT 1 FROM pg_trigger tr WHERE tr.tgrelid=c.oid AND tr.tgname=('i_trigger_'||t.table_uuid)::name)
              THEN ('lake_inner_'||t.table_uuid)::name ELSE (t.table_name||'_inner')::name END
      JOIN lake_catalog.lake_table_status s ON s.namespace=t.namespace AND s.tablename=t.table_name
      JOIN lake_catalog.table_flush_sequence g ON g.namespace=t.namespace AND g.table_name=t.table_name
      JOIN lake_catalog.flush_state f ON f.namespace=t.namespace AND f.table_name=t.table_name
      JOIN lake_catalog.snapshot m ON m.table_id=t.id AND m.snapshot_id=t.current_snapshot_id
      JOIN pg_class p ON p.relnamespace=c.relnamespace AND p.relowner=c.relowner AND p.relkind='f'
          AND p.relname::text=t.table_name||'_snap'||
            (g.current_suffix_n-CASE WHEN f.flush_status='running' THEN 1 ELSE 0 END)
     WHERE c.oid=$1::oid AND c.relkind='v' AND NOT s.is_deleted
       -- relation_oid is local diagnostic metadata. If absent, both GV
       -- views must depend on this exact Snap, not just its generated name.
       AND CASE WHEN jsonb_exists(m.summary,'relation_oid') THEN
                    p.oid::text=(m.summary->>'relation_oid')
                ELSE iv.relname::text='lake_inner_'||t.table_uuid AND
                  (SELECT count(DISTINCT w.ev_class)
                     FROM pg_rewrite w JOIN pg_depend d ON d.objid=w.oid
                    WHERE w.ev_class IN (c.oid,iv.oid) AND w.ev_type='1'
                      AND d.classid='pg_rewrite'::regclass AND d.refclassid='pg_class'::regclass
                      AND d.refobjid=p.oid)=2 END
       AND s.owner=r.rolname::text AND g.current_snapshot_id=t.current_snapshot_id AND g.next_row_id>=0
       AND f.snapshot_id=t.current_snapshot_id AND
       ((f.flush_status='idle' AND g.current_suffix_n>0)
        OR (f.flush_status='running' AND f.stage='freeze' AND g.current_suffix_n>1))
$state$;

CREATE FUNCTION lake_catalog.gv_view_columns(p_relation regclass) RETURNS text
LANGUAGE sql STABLE STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $cols$
    SELECT string_agg(quote_ident(a.attname::text),', ' ORDER BY a.attnum)
      FROM pg_attribute a WHERE a.attrelid=$1::oid AND a.attnum>0
       AND NOT a.attisdropped AND a.attname<>'row_id'
$cols$;

-- The template for replacement generations is the previous Delta. Its
-- physical row_id need not be last after an ADD COLUMN.
CREATE FUNCTION lake_catalog.gv_view_make_generation(
    p_schema text, p_name text, p_template regclass, p_gen bigint, p_layout text
) RETURNS void LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $make$
DECLARE
    dt text := format('%I.%I',p_schema,p_name||'_dt'||p_gen);
    del text := format('%I.%I',p_schema,p_name||'_del'||p_gen);
    snap text := format('%I.%I',p_schema,p_name||'_snap'||p_gen);
    defs text;
    storage text := 'astore';
    key_am text := 'btree';
    row_constraint text := CASE WHEN p_layout='projection' THEN 'PRIMARY KEY' ELSE 'NOT NULL' END;
BEGIN
    PERFORM lake_catalog.gv_view_admin(p_schema);
    IF octet_length(p_name||'_snap'||p_gen) > current_setting('max_identifier_length')::int THEN
        RAISE EXCEPTION 'oversized generation name' USING ERRCODE='42622';
    END IF;
    SELECT string_agg(format('%I %s%s',attname,format_type(atttypid,atttypmod),
                           CASE WHEN attnotnull THEN ' NOT NULL' ELSE ' ' END),', ' ORDER BY attnum)
      INTO defs FROM pg_attribute WHERE attrelid=p_template::oid AND attnum>0
        AND NOT attisdropped AND attname<>'row_id';
    -- The first generation inherits the template. On rotation the previous
    -- Delta is the template, so changing a session default cannot change AMs.
    IF EXISTS (SELECT 1 FROM pg_class c WHERE c.oid=p_template::oid
               AND EXISTS (SELECT 1 FROM unnest(c.reloptions) AS o(opt) WHERE lower(o.opt)='storage_type=ustore')) THEN
        storage := 'ustore';
        key_am := 'ubtree';
    END IF;
    EXECUTE format('CREATE TABLE %s (%s, row_id bigint %s) WITH (storage_type=%s)',dt,defs,row_constraint,storage);
    EXECUTE format('CREATE TABLE %s (row_id bigint %s) WITH (storage_type=%s)',del,row_constraint,storage);
    IF p_layout='gv' THEN
        EXECUTE format('CREATE INDEX ON %s USING %s (row_id)',dt,key_am);
    END IF;
    IF p_layout<>'projection' THEN
        EXECUTE format('CREATE INDEX ON %s USING %s (row_id)',del,key_am);
    END IF;
    -- A function-local DStore row selection applies only to Delta/Delete.
    -- Snap and its private FDW catalog objects use the database tablespace.
    IF current_setting('default_tablespace')='og_dstore_row' THEN
        PERFORM set_config('default_tablespace','',true);
    END IF;
    EXECUTE format('CREATE FOREIGN TABLE %s (%s, row_id bigint NOT NULL)
        SERVER lake_srv OPTIONS (binding_mode ''create'', lake_schema ''main'')',snap,defs);
    PERFORM lake_catalog.private_oid(dt);
    PERFORM lake_catalog.private_oid(del);
    PERFORM lake_catalog.private_oid(snap);
END;
$make$;

-- Use the same masks in both independent views and in the OLD lookup.
-- The active Delta is never filtered by its own tombstones. During freeze
-- the previous Delta sees only the new tombstones and Snap sees both sets.
CREATE FUNCTION lake_catalog.gv_view_query(p_schema text,p_name text,p_gen bigint,p_frozen boolean,
    p_columns text,p_identity boolean)
RETURNS text LANGUAGE plpgsql STRICT STABLE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $query$
DECLARE
    dt text := format('%I.%I',p_schema,p_name||'_dt'||p_gen);
    del text := format('%I.%I',p_schema,p_name||'_del'||p_gen);
    snap text := format('%I.%I',p_schema,p_name||'_snap'||(p_gen-CASE WHEN p_frozen THEN 1 ELSE 0 END));
    cols text := CASE WHEN p_identity THEN p_columns || ', row_id AS _row_id' ELSE p_columns END;
    qry text;
    filter_del text;
BEGIN
    filter_del := format('NOT EXISTS (SELECT 1 FROM %s d WHERE d.row_id=s.row_id)',del);
    qry := format('SELECT %s FROM %s',cols,dt);
    IF p_frozen THEN
        qry := qry || format(' UNION ALL SELECT %s FROM %I.%I s WHERE %s',
                               cols,p_schema,p_name||'_dt'||(p_gen-1),filter_del);
        filter_del := filter_del || format(' AND NOT EXISTS
           (SELECT 1 FROM %I.%I d WHERE d.row_id=s.row_id)',p_schema,p_name||'_del'||(p_gen-1));
    END IF;
    RETURN qry || format(' UNION ALL SELECT %s FROM %s s WHERE %s',cols,snap,filter_del);
END;
$query$;

CREATE FUNCTION lake_catalog.gv_view_define(p_schema text,p_name text,p_gen bigint,p_frozen boolean,
    p_inner text)
RETURNS void LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $define$
DECLARE
    host text := format('%I.%I',p_schema,p_name);
    inner_view text := format('%I.%I',p_schema,p_inner);
    dt text := format('%I.%I',p_schema,p_name||'_dt'||p_gen);
    cols text;
    qry text;
BEGIN
    PERFORM lake_catalog.gv_view_admin(p_schema);
    cols := lake_catalog.gv_view_columns(dt::regclass);
    EXECUTE format('CREATE OR REPLACE VIEW %s AS %s',inner_view,
                   lake_catalog.gv_view_query(p_schema,p_name,p_gen,p_frozen,cols,true));
    PERFORM lake_catalog.private_oid(inner_view);
    IF p_inner=p_name||'_inner' THEN
        qry := format('SELECT %s FROM %s',cols,inner_view);
    ELSE
        qry := lake_catalog.gv_view_query(p_schema,p_name,p_gen,p_frozen,cols,false);
    END IF;
    EXECUTE format('CREATE OR REPLACE VIEW %s AS %s',host,qry);
END;
$define$;

-- CACHE 1 keeps the allocation watermark valid across connections when
-- generations change. Reject unsafe settings before consuming a value.
CREATE FUNCTION lake_catalog.gv_view_check_sequence(p_seq regclass) RETURNS void
LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $check_seq$
DECLARE
    unsafe_sequence boolean;
BEGIN
    EXECUTE format('SELECT is_cycled OR increment_by<=0 OR cache_value<>1 FROM %s',p_seq)
        INTO STRICT unsafe_sequence;
    IF unsafe_sequence IS DISTINCT FROM false THEN
        RAISE EXCEPTION 'GV row ID sequence must be increasing and non-cycling with CACHE 1'
          USING ERRCODE='23505';
    END IF;
END;
$check_seq$;

-- Fallback for unmodified INSERT/UPDATE/DELETE statements. The native path
-- obtains row identity from the target slot instead of this OLD lookup.
CREATE FUNCTION lake_catalog.gv_view_legacy_dml() RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $legacy$
DECLARE
    v record;
    dt text;
    del text;
    iv text;
    seq_name text;
    cols text;
    vals text;
    differs text;
    sets text;
    rid bigint;
    hits bigint;
    overlaps_delta boolean;
BEGIN
    SELECT s.* INTO v FROM (SELECT 1) probe
        LEFT JOIN lake_catalog.gv_view_state(TG_RELID::regclass) s ON true;
    IF v.ns IS NULL OR TG_NARGS<>1
       OR TG_NAME::text IS DISTINCT FROM (CASE WHEN v.inner_name=v.tbl||'_inner' THEN 'gv_view_dml'
              ELSE lower(substr(TG_OP,1,1))||'_trigger_'||v.uid END)
       OR TG_WHEN<>'INSTEAD OF' OR TG_LEVEL<>'ROW' OR TG_OP NOT IN ('INSERT','UPDATE','DELETE')
       OR TG_ARGV[0] IS DISTINCT FROM v.uid THEN
        RAISE EXCEPTION 'invalid GV fallback target' USING ERRCODE='55000';
    END IF;
    IF v.blocked THEN
        RAISE EXCEPTION 'GV table is read-only' USING ERRCODE='25006';
    END IF;
    dt := lake_catalog.object_name(TG_RELID::regclass,'_dt'||v.gen);
    del := lake_catalog.object_name(TG_RELID::regclass,'_del'||v.gen);
    PERFORM lake_catalog.generation_object(TG_RELID::regclass,dt::regclass::oid,'_dt'||v.gen,'r');
    PERFORM lake_catalog.generation_object(TG_RELID::regclass,del::regclass::oid,'_del'||v.gen,'r');

    SELECT string_agg(quote_ident(attname::text),',' ORDER BY attnum),
           string_agg(format('($1).%I',attname),',' ORDER BY attnum),
           string_agg(format('s.%I IS NOT DISTINCT FROM ($1).%I',attname,attname),' AND ' ORDER BY attnum),
           string_agg(format('%I=($1).%I',attname,attname),',' ORDER BY attnum)
      INTO cols,vals,differs,sets
      FROM pg_attribute WHERE attrelid=TG_RELID AND attnum>0 AND NOT attisdropped;
    PERFORM pg_advisory_xact_lock_shared(hashtext(v.tbl)::bigint);
    IF TG_OP='INSERT' THEN
        seq_name := lake_catalog.object_name(TG_RELID::regclass,'_row_id_seq');
        PERFORM lake_catalog.generation_object(TG_RELID::regclass,seq_name::regclass::oid,'_row_id_seq','S');
        PERFORM lake_catalog.gv_view_check_sequence(seq_name::regclass);
        IF v.inner_name=v.tbl||'_inner' THEN
            rid := nextval(seq_name::regclass);
        ELSE
            -- The same statement takes its snapshot before nextval. It
            -- cannot see a later ID concurrently allocated and committed
            -- by another connection while this trigger is still running.
            EXECUTE format('WITH allocated AS (SELECT nextval($1)::bigint AS id)
                     SELECT a.id, EXISTS (SELECT 1 FROM %s d WHERE d.row_id>=a.id)
                       FROM allocated a',dt)
                INTO rid,overlaps_delta USING seq_name::regclass;
        END IF;
        IF rid<v.row_floor OR rid>=9223372036854775807 THEN
            RAISE EXCEPTION 'invalid GV row ID sequence' USING ERRCODE='55000';
        END IF;
        IF overlaps_delta THEN
            RAISE EXCEPTION 'GV sequence overlaps active row IDs' USING ERRCODE='23505';
        END IF;
    ELSE
        -- OLD exposes business columns only. For a GV layout reconstruct
        -- the visible base rows by generation, without reading OLD._row_id
        -- or assuming the public view depends on its private counterpart.
        IF v.inner_name=v.tbl||'_inner' THEN
            iv := format('%I.%I',v.ns,v.inner_name);
        ELSE
            iv := '(' || lake_catalog.gv_view_query(v.ns,v.tbl,v.gen,v.frozen,cols,true) || ')';
        END IF;
        EXECUTE format('SELECT count(*),min(_row_id) FROM %s s WHERE %s',iv,differs)
            INTO hits,rid USING OLD;
        IF hits<>1 THEN
            RAISE EXCEPTION 'GV OLD does not identify one row' USING ERRCODE='40001';
        END IF;
        PERFORM pg_advisory_xact_lock(lake_catalog.lake_row_dml_lock_key(v.ns,v.tbl,rid));
        EXECUTE format('SELECT CASE WHEN count(*)=1 AND bool_and(%s) THEN 1 ELSE 0 END
                        FROM %s s WHERE _row_id=$2',differs,iv)
            INTO hits USING OLD,rid;
        IF hits<>1 THEN
            RAISE EXCEPTION 'GV target row changed while waiting' USING ERRCODE='40001';
        END IF;
    END IF;

    IF EXISTS (SELECT 1 FROM lake_catalog._file_staging s
       LEFT JOIN lake_catalog._row_range_facts f
          ON f.ns=s.namespace AND f.table_name=s.table_name AND f.file_path=s.file_path
          AND (f.end_snapshot IS NULL OR f.end_snapshot>v.snap)
       WHERE s.namespace=v.ns AND s.table_name=v.tbl
         AND (f.first_row_id IS NULL OR (rid>=f.first_row_id AND rid<f.row_upper))) THEN
        RAISE EXCEPTION 'GV target row overlaps unfinished import' USING ERRCODE='55000';
    END IF;
    IF TG_OP<>'INSERT' THEN
        IF TG_OP='UPDATE' THEN
            EXECUTE format('UPDATE %s SET %s WHERE row_id=$2',dt,sets) USING NEW,rid;
        ELSE
            EXECUTE format('DELETE FROM %s WHERE row_id=$1',dt) USING rid;
        END IF;
        GET DIAGNOSTICS hits = ROW_COUNT;
        IF hits>1 THEN
            RAISE EXCEPTION 'duplicate GV row ID' USING ERRCODE='21000';
        END IF;
        IF hits=0 THEN
            EXECUTE format('INSERT INTO %s(row_id) VALUES($1)',del) USING rid;
        END IF;
        IF TG_OP='DELETE' THEN RETURN OLD; END IF;
        IF hits=1 THEN RETURN NEW; END IF;
    END IF;
    EXECUTE format('INSERT INTO %s(%s,row_id) SELECT %s,$2',dt,cols,vals) USING NEW,rid;
    RETURN NEW;
END;
$legacy$;

CREATE FUNCTION lake_catalog.gv_view_register_fields(p_src regclass,p_tid bigint,p_ver bigint)
RETURNS void LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $fields$
BEGIN
    INSERT INTO lake_catalog.schema(table_id,schema_id) VALUES(p_tid,p_ver);
    INSERT INTO lake_catalog.schema_field(table_id,schema_id,attribute_id,attribute_name,
              attribute_required,attribute_type,attribute_initial_default,attribute_write_default,
              pg_type,pg_modifier,gs_type,gs_typemod)
        SELECT p_tid,p_ver,(row_number() OVER (ORDER BY a.attnum))::int,a.attname::text,
               a.attnotnull,format_type(a.atttypid,a.atttypmod),
               coalesce(f.attribute_initial_default,pg_get_expr(d.adbin,d.adrelid)),
               coalesce(f.attribute_write_default,pg_get_expr(d.adbin,d.adrelid)),
               t.typname::text,a.atttypmod::text,a.atttypid::regtype,a.atttypmod
          FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid
          LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
          LEFT JOIN lake_catalog.schema_field f ON f.table_id=p_tid AND f.schema_id=p_ver-1
             AND f.attribute_name=a.attname::text
         WHERE a.attrelid=p_src::oid AND a.attnum>0 AND NOT a.attisdropped AND a.attname<>'row_id';
    INSERT INTO lake_catalog.column_attributes(namespace,table_name,table_uuid,column_name,
              iceberg_type,pg_type,pg_modifier,is_not_null,attribute_write_default,begin_snapshot_id)
        SELECT t.namespace,t.table_name,t.table_uuid,f.attribute_name,f.attribute_type,
               f.pg_type,f.pg_modifier,f.attribute_required,f.attribute_write_default,t.current_snapshot_id
          FROM lake_catalog.schema_field f JOIN lake_catalog.table_info t ON t.id=f.table_id
         WHERE f.table_id=p_tid AND f.schema_id=p_ver AND NOT EXISTS
               (SELECT 1 FROM lake_catalog.column_attributes c
                 WHERE c.table_uuid=t.table_uuid AND c.column_name=f.attribute_name);
END;
$fields$;

-- Keep the original projection fixture as a compatibility case. The two
-- GV fixtures differ only in whether Delta has a row_id lookup index.
CREATE FUNCTION lake_catalog.create_view_table(p_schema text,p_name text,p_template regclass,p_layout text)
RETURNS regclass LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $create$
DECLARE
    admin_oid oid;
    host text := format('%I.%I',p_schema,p_name);
    seq_name text := format('%I.%I',p_schema,p_name||'_row_id_seq');
    tbl_uuid text := gen_random_uuid()::text;
    iv_name text := CASE WHEN p_layout='projection' THEN p_name||'_inner' ELSE 'lake_inner_'||tbl_uuid END;
    ms bigint := floor(extract(epoch FROM clock_timestamp())*1000)::bigint;
    tbl_id bigint;
    a record;
BEGIN
    admin_oid := lake_catalog.gv_view_admin(p_schema);
    IF p_layout NOT IN ('projection','gv','gv_no_dt_index') THEN
        RAISE EXCEPTION 'unknown GV view layout' USING ERRCODE='22023';
    END IF;
    IF octet_length(p_name||'_row_id_seq')>current_setting('max_identifier_length')::int
       OR EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
          WHERE n.nspname::text=p_schema AND c.relname::text IN (p_name,iv_name)) THEN
        RAISE EXCEPTION 'invalid or occupied GV view name' USING ERRCODE='42P07';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE oid=p_template::oid AND relowner=admin_oid AND relkind='r') THEN
        RAISE EXCEPTION 'expected an administrator-owned table template' USING ERRCODE='42809';
    END IF;
    PERFORM lake_catalog.payload_columns(p_template);
    IF EXISTS (SELECT 1 FROM pg_attrdef WHERE adrelid=p_template::oid AND
       adbin::text ~ 'FUNCEXPR|NEXTVALUEEXPR|OPEXPR|SUBLINK|SQLVALUEFUNCTION|CASEEXPR|COERCEVIAIO') THEN
        RAISE EXCEPTION 'only constant defaults are supported by GV views' USING ERRCODE='0A000';
    END IF;
    PERFORM lake_catalog.gv_view_make_generation(p_schema,p_name,p_template,1,p_layout);
    EXECUTE format('CREATE SEQUENCE %s MINVALUE 0 START WITH 0 CACHE 1 NO CYCLE',seq_name);
    PERFORM lake_catalog.private_oid(seq_name);
    PERFORM lake_catalog.gv_view_define(p_schema,p_name,1,false,iv_name);
    FOR a IN SELECT attname,pg_get_expr(d.adbin,d.adrelid) AS expr
             FROM pg_attribute x JOIN pg_attrdef d ON d.adrelid=x.attrelid AND d.adnum=x.attnum
             WHERE x.attrelid=p_template::oid AND NOT x.attisdropped LOOP
        EXECUTE format('ALTER VIEW %s ALTER COLUMN %I SET DEFAULT %s',host,a.attname,a.expr);
    END LOOP;
    LOCK TABLE lake_catalog.namespace IN SHARE ROW EXCLUSIVE MODE;
    INSERT INTO lake_catalog.namespace(namespace,schema_name)
        SELECT p_schema,p_schema WHERE NOT EXISTS (SELECT 1 FROM lake_catalog.namespace WHERE namespace=p_schema);
    INSERT INTO lake_catalog.table_info(namespace,table_name,table_uuid,format_version,
           location,current_schema_id,current_snapshot_id,default_spec_id,last_updated_ms)
        VALUES(p_schema,p_name,tbl_uuid,3,host,1,1,0,ms) RETURNING id INTO tbl_id;
    INSERT INTO lake_catalog.lake_table_status(namespace,tablename,owner)
        VALUES(p_schema,p_name,current_user);
    INSERT INTO lake_catalog.table_flush_sequence(namespace,table_name,current_suffix_n,next_row_id,current_snapshot_id)
        VALUES(p_schema,p_name,1,0,1);
    INSERT INTO lake_catalog.flush_state(namespace,table_name,snapshot_id)
        VALUES(p_schema,p_name,1);
    INSERT INTO lake_catalog.snapshot(table_id,snapshot_id,timestamp_ms,schema_id,sequence_number,summary)
        VALUES(tbl_id,1,ms,1,1,json_build_object('rows',0,'relation_oid',
          lake_catalog.object_name(host::regclass,'_snap1')::regclass::oid::bigint)::text::jsonb);
    PERFORM lake_catalog.gv_view_register_fields(p_template,tbl_id,1);
    IF p_layout='projection' THEN
        EXECUTE format('CREATE TRIGGER gv_view_dml INSTEAD OF INSERT OR UPDATE OR DELETE ON %s
                        FOR EACH ROW EXECUTE PROCEDURE lake_catalog.gv_view_legacy_dml(%L)',host,tbl_uuid);
    ELSE
        FOR a IN SELECT * FROM (VALUES ('i','INSERT'),('u','UPDATE'),('d','DELETE')) AS events(prefix,op) LOOP
            EXECUTE format('CREATE TRIGGER %I INSTEAD OF %s ON %s
                            FOR EACH ROW EXECUTE PROCEDURE lake_catalog.gv_view_legacy_dml(%L)',
                            a.prefix||'_trigger_'||tbl_uuid,a.op,host,tbl_uuid);
        END LOOP;
    END IF;
    RETURN host::regclass;
END;
$create$;

CREATE FUNCTION lake_catalog.create_view_table(p_schema text,p_name text,p_template regclass)
RETURNS regclass LANGUAGE sql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp
AS $compat$ SELECT lake_catalog.create_view_table($1,$2,$3,'projection'::text) $compat$;

-- LOCK TABLE does not accept a view. Setting the same verified owner takes
-- AccessExclusiveLock without overwriting either layout's current rule.
CREATE FUNCTION lake_catalog.gv_view_lock(p_host regclass) RETURNS void
LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $lock$
DECLARE
    v record;
BEGIN
    SELECT s.* INTO v FROM (SELECT 1) probe LEFT JOIN lake_catalog.gv_view_state(p_host) s ON true;
    IF v.ns IS NULL OR v.blocked THEN
        RAISE EXCEPTION 'unknown, read-only or stale GV view' USING ERRCODE='55000';
    END IF;
    PERFORM lake_catalog.gv_view_admin(v.ns);
    EXECUTE format('ALTER VIEW %I.%I OWNER TO %I',v.ns,v.tbl,current_user);
    IF format('%I.%I',v.ns,v.tbl)::regclass::oid<>p_host::oid THEN
        RAISE EXCEPTION 'GV view changed during maintenance' USING ERRCODE='40001';
    END IF;
    IF EXISTS (SELECT 1 FROM lake_catalog._file_staging WHERE namespace=v.ns AND table_name=v.tbl) THEN
        RAISE EXCEPTION 'GV table has an unfinished import' USING ERRCODE='55000';
    END IF;
END;
$lock$;

-- Capture the watermark before retiring a writable pair. The sequence
-- stays the sole allocator. A reset must never overwrite an older identity.
CREATE FUNCTION lake_catalog.gv_view_watermark(p_host regclass,p_floor bigint,p_gen bigint) RETURNS bigint
LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $watermark$
DECLARE
    seq_name text := lake_catalog.object_name(p_host,'_row_id_seq');
    dt text := lake_catalog.object_name(p_host,'_dt'||p_gen);
    next_id bigint;
    overlaps_delta boolean;
BEGIN
    PERFORM lake_catalog.generation_object(p_host,seq_name::regclass::oid,'_row_id_seq','S');
    PERFORM lake_catalog.gv_view_check_sequence(seq_name::regclass);
    PERFORM lake_catalog.generation_object(p_host,dt::regclass::oid,'_dt'||p_gen,'r');
    EXECUTE format('SELECT CASE WHEN is_called THEN last_value+1 ELSE last_value END FROM %s',seq_name)
        INTO next_id;
    -- Maintenance holds the public DDL lock, so this indexed probe (one
    -- scan in the no-index fixture) cannot race a legitimate allocator.
    EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s WHERE row_id>=$1)',dt)
        INTO overlaps_delta USING next_id;
    IF next_id<p_floor OR overlaps_delta THEN
        RAISE EXCEPTION 'invalid GV row ID sequence' USING ERRCODE='55000';
    END IF;
    RETURN next_id;
END;
$watermark$;

-- Freeze starts the next writable pair while preserving the old snapshot.
-- Commit each maintenance function separately, as with native lake DDL.
CREATE FUNCTION lake_catalog.freeze_view_table(p_host regclass) RETURNS regclass
LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $freeze$
DECLARE
    v record;
    gen_next bigint;
    older_dt regclass;
    next_layout text;
    next_id bigint;
BEGIN
    PERFORM lake_catalog.gv_view_lock(p_host);
    SELECT s.* INTO v FROM (SELECT 1) probe LEFT JOIN lake_catalog.gv_view_state(p_host) s ON true;
    IF v.ns IS NULL OR v.blocked OR v.frozen THEN
        RAISE EXCEPTION 'GV freeze requires a writable idle table' USING ERRCODE='55000';
    END IF;
    next_id := lake_catalog.gv_view_watermark(p_host,v.row_floor,v.gen);
    gen_next := v.gen+1;
    older_dt := lake_catalog.object_name(p_host,'_dt'||v.gen)::regclass;
    -- Test the actual key. Unrelated business indexes do not identify a
    -- row_id lookup path and must not change the next generation's layout.
    IF v.inner_name=v.tbl||'_inner' THEN
        next_layout := 'projection';
    ELSIF EXISTS (SELECT 1 FROM pg_index i
                    JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
                    JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am am ON am.oid=c.relam
                   WHERE i.indrelid=older_dt::oid AND a.attname='row_id' AND am.amname IN ('btree','ubtree')
                     AND i.indnatts=1 AND i.indisready AND i.indisvalid AND i.indpred IS NULL) THEN
        next_layout := 'gv';
    ELSE
        next_layout := 'gv_no_dt_index';
    END IF;
    PERFORM lake_catalog.gv_view_make_generation(v.ns,v.tbl,older_dt,gen_next,next_layout);
    PERFORM lake_catalog.gv_view_define(v.ns,v.tbl,gen_next,true,v.inner_name);
    UPDATE lake_catalog.table_flush_sequence SET current_suffix_n=gen_next,
          next_row_id=next_id
      WHERE namespace=v.ns AND table_name=v.tbl;
    UPDATE lake_catalog.flush_state SET stage='freeze',flush_status='running',stage_seq=1,
           started_at=clock_timestamp(),updated_at=clock_timestamp()
      WHERE namespace=v.ns AND table_name=v.tbl;
    RETURN lake_catalog.object_name(p_host,'_snap'||gen_next)::regclass;
END;
$freeze$;

CREATE FUNCTION lake_catalog.gv_view_stage(regclass) RETURNS bigint
AS 'MODULE_PATHNAME', 'og_lake_gv_stage_view' LANGUAGE C STRICT VOLATILE NOT FENCED
SET search_path = pg_catalog, pg_temp SET query_dop = 1;
REVOKE ALL ON FUNCTION lake_catalog.gv_view_stage(regclass) FROM PUBLIC;

-- Reassemble just the frozen data. The active Delta and Delete are external
-- to this snapshot and continue masking stale rows after publication.
CREATE FUNCTION lake_catalog.publish_view_table(p_host regclass) RETURNS bigint
LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp
SET query_dop=1 AS $publish$
DECLARE
    v record;
    cols text;
    dt text;
    del text;
    old_snap text;
    candidate text;
    next_snapshot bigint;
    next_id bigint;
    nrows bigint;
    ms bigint;
BEGIN
    PERFORM lake_catalog.gv_view_lock(p_host);
    SELECT s.* INTO v FROM (SELECT 1) probe LEFT JOIN lake_catalog.gv_view_state(p_host) s ON true;
    IF v.ns IS NULL OR v.blocked OR NOT v.frozen THEN
        RAISE EXCEPTION 'GV publish requires a frozen table' USING ERRCODE='55000';
    END IF;
    next_id := lake_catalog.gv_view_watermark(p_host,v.row_floor,v.gen);
    next_snapshot := v.snap+1;
    cols := lake_catalog.gv_view_columns(p_host);
    dt := lake_catalog.object_name(p_host,'_dt'||(v.gen-1));
    del := lake_catalog.object_name(p_host,'_del'||(v.gen-1));
    old_snap := lake_catalog.object_name(p_host,'_snap'||(v.gen-1));
    candidate := lake_catalog.object_name(p_host,'_snap'||v.gen);
    PERFORM lake_catalog.generation_object(p_host,candidate::regclass::oid,'_snap'||v.gen,'f');
    -- NULL means the existing direct-file writer declined *before* writing.
    nrows := lake_catalog.gv_view_stage(p_host);
    IF nrows IS NULL THEN
        EXECUTE format('SELECT count(*) FROM %s',candidate) INTO nrows;
        IF nrows<>0 THEN
            RAISE EXCEPTION 'GV publication target must be empty' USING ERRCODE='55000';
        END IF;
        EXECUTE format('INSERT INTO %s (%s,row_id)
           SELECT %s,row_id FROM %s
           UNION ALL SELECT %s,row_id FROM %s s
           WHERE NOT EXISTS (SELECT 1 FROM %s d WHERE d.row_id=s.row_id)',
           candidate,cols,cols,dt,cols,old_snap,del);
        GET DIAGNOSTICS nrows = ROW_COUNT;
    END IF;
    PERFORM lake_catalog.gv_view_define(v.ns,v.tbl,v.gen,false,v.inner_name);
    ms := floor(extract(epoch FROM clock_timestamp())*1000)::bigint;
    INSERT INTO lake_catalog.snapshot(table_id,snapshot_id,timestamp_ms,schema_id,
           parent_snapshot_id,sequence_number,summary)
        VALUES(v.tid,next_snapshot,ms,v.ver,v.snap,v.gen,
               json_build_object('rows',nrows,'relation_oid',candidate::regclass::oid::bigint)::text::jsonb);
    UPDATE lake_catalog.table_info SET current_snapshot_id=next_snapshot,last_updated_ms=ms
      WHERE id=v.tid AND current_snapshot_id=v.snap;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'GV snapshot changed during publication' USING ERRCODE='40001';
    END IF;
    UPDATE lake_catalog.table_flush_sequence SET current_snapshot_id=next_snapshot,
           next_row_id=next_id,
           last_flush_at=clock_timestamp()
      WHERE namespace=v.ns AND table_name=v.tbl;
    -- Offsets from the imported source belong to the previous snapshot.
    UPDATE lake_catalog._row_range_facts SET end_snapshot=next_snapshot
      WHERE ns=v.ns AND table_name=v.tbl AND end_snapshot IS NULL AND begin_snapshot<=v.snap;
    UPDATE lake_catalog.flush_state SET flush_status='idle',stage='publish',stage_seq=2,
           snapshot_id=next_snapshot,updated_at=clock_timestamp()
      WHERE namespace=v.ns AND table_name=v.tbl;
    EXECUTE format('DROP TABLE %s,%s RESTRICT',dt,del);
    RETURN v.gen;
END;
$publish$;

-- Add a scalar business attribute at the physical tail (after row_id).
-- Rebuild the inner view so its external projection still ends in _row_id.
-- The public view keeps its OID, grants, dependencies and triggers.
CREATE FUNCTION lake_catalog.add_view_column(p_host regclass,p_column text,p_type regtype,
    p_default text DEFAULT NULL) RETURNS void
LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $add$
DECLARE
    v record;
    dt text;
    snap text;
    inner_view text;
    old_name text;
    decl text;
BEGIN
    IF p_host IS NULL OR p_column IS NULL OR p_type IS NULL
       OR octet_length(p_column)>current_setting('max_identifier_length')::int
       OR lower(p_column) IN ('row_id','_row_id','_last_updated_sequence_number','_file','_pos','_deleted','_spec_id')
       OR NOT EXISTS (SELECT 1 FROM pg_type WHERE oid=p_type::oid AND typnamespace=(SELECT oid FROM pg_namespace WHERE nspname='pg_catalog')) THEN
        RAISE EXCEPTION 'invalid GV column declaration' USING ERRCODE='0A000';
    END IF;
    PERFORM lake_catalog.gv_view_lock(p_host);
    SELECT s.* INTO v FROM (SELECT 1) probe LEFT JOIN lake_catalog.gv_view_state(p_host) s ON true;
    IF v.ns IS NULL OR v.blocked OR v.frozen THEN
        RAISE EXCEPTION 'GV ADD COLUMN requires a writable idle table' USING ERRCODE='55000';
    END IF;
    dt := lake_catalog.object_name(p_host,'_dt'||v.gen);
    snap := lake_catalog.object_name(p_host,'_snap'||v.gen);
    decl := format('%I %s',p_column,format_type(p_type::oid,NULL));
    IF p_default IS NOT NULL THEN
        -- Native lake integer defaults require a numeric token. Convert to
        -- bigint before emitting it so arbitrary SQL never reaches EXECUTE.
        decl := decl||' DEFAULT '||CASE WHEN p_type IN ('int2'::regtype,'int4'::regtype,'int8'::regtype)
                  THEN p_default::bigint::text ELSE quote_literal(p_default) END;
    END IF;
    EXECUTE format('ALTER TABLE %s ADD COLUMN %s',dt,decl);
    EXECUTE format('ALTER FOREIGN TABLE %s ADD COLUMN %s',snap,decl);
    inner_view := format('%I.%I',v.ns,v.inner_name);
    old_name := v.inner_name||'_old';
    EXECUTE format('ALTER VIEW %s RENAME TO %I',inner_view,old_name);
    PERFORM lake_catalog.gv_view_define(v.ns,v.tbl,v.gen,false,v.inner_name);
    EXECUTE format('DROP VIEW %I.%I RESTRICT',v.ns,old_name);
    IF p_default IS NOT NULL THEN
        EXECUTE format('ALTER VIEW %I.%I ALTER COLUMN %I SET DEFAULT %L',v.ns,v.tbl,p_column,p_default);
    END IF;
    PERFORM lake_catalog.gv_view_register_fields(dt::regclass,v.tid,v.ver+1);
    UPDATE lake_catalog.table_info SET current_schema_id=v.ver+1,
           last_updated_ms=floor(extract(epoch FROM clock_timestamp())*1000)::bigint
      WHERE id=v.tid;
END;
$add$;

REVOKE ALL ON FUNCTION lake_catalog.gv_view_legacy_dml(),
    lake_catalog.gv_view_register_fields(regclass,bigint,bigint),
    lake_catalog.gv_view_admin(text),lake_catalog.gv_view_state(regclass),
    lake_catalog.gv_view_columns(regclass),lake_catalog.gv_view_lock(regclass),
    lake_catalog.gv_view_check_sequence(regclass),
    lake_catalog.gv_view_watermark(regclass,bigint,bigint),
    lake_catalog.gv_view_make_generation(text,text,regclass,bigint,text),
    lake_catalog.gv_view_query(text,text,bigint,boolean,text,boolean),
    lake_catalog.gv_view_define(text,text,bigint,boolean,text),
    lake_catalog.create_view_table(text,text,regclass),
    lake_catalog.create_view_table(text,text,regclass,text),
    lake_catalog.freeze_view_table(regclass),lake_catalog.publish_view_table(regclass),
    lake_catalog.add_view_column(regclass,text,regtype,text),
    lake_catalog.lake_row_dml_lock_key(text,text,bigint) FROM PUBLIC;
REVOKE ALL ON lake_catalog.outer_index_info,lake_catalog.inner_index_info,
    lake_catalog.flush_snapshot_history,lake_catalog.vector_index_version_map,
    lake_catalog.index_info,lake_catalog.gv_view_indexes,
    lake_catalog.gv_view_snapshot_indexes FROM PUBLIC;

-- Convert the SDK's zero-based file position into stable table identity.
-- Ranges are half-open in both the row and snapshot dimensions. Reject
-- ambiguity, including an input interval colliding with a different file.
CREATE FUNCTION lake_catalog.gv_view_row_id(p_host regclass,p_snapshot bigint,p_path text,
    p_offset bigint,p_physical bigint DEFAULT NULL) RETURNS bigint
LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $resolve$
DECLARE
    v record;
    rid bigint;
    hits bigint;
    stored boolean;
BEGIN
    IF p_snapshot IS NULL OR p_offset IS NULL OR p_offset<0 OR p_path IS NULL THEN
        RAISE EXCEPTION 'invalid GV file position' USING ERRCODE='22023';
    END IF;
    SELECT s.* INTO v FROM (SELECT 1) probe LEFT JOIN lake_catalog.gv_view_state(p_host) s ON true;
    IF v.ns IS NULL OR NOT EXISTS (SELECT 1 FROM lake_catalog.snapshot
            WHERE table_id=v.tid AND snapshot_id=p_snapshot) THEN
        RAISE EXCEPTION 'unknown GV snapshot' USING ERRCODE='55000';
    END IF;
    SELECT count(*),min(first_row_id+(p_offset-row_offset)),bool_and(has_physical_row_id)
      INTO hits,rid,stored
      FROM lake_catalog._row_range_facts
     WHERE ns=v.ns AND table_name=v.tbl AND file_path=p_path
       AND begin_snapshot<=p_snapshot AND (end_snapshot IS NULL OR p_snapshot<end_snapshot)
       AND row_offset>=0 AND p_offset>=row_offset AND p_offset-row_offset<row_upper-first_row_id;
    IF hits<>1 OR stored<>(p_physical IS NOT NULL) OR (stored AND rid<>p_physical)
       OR (SELECT count(*) FROM lake_catalog._row_range_facts
              WHERE ns=v.ns AND table_name=v.tbl AND first_row_id<=rid AND rid<row_upper
                AND begin_snapshot<=p_snapshot AND (end_snapshot IS NULL OR p_snapshot<end_snapshot))<>1 THEN
        RAISE EXCEPTION 'ambiguous, missing or inconsistent GV file position' USING ERRCODE='55000';
    END IF;
    RETURN rid;
END;
$resolve$;

-- Local SDK boundary fixture. Import one committed native source without
-- row_id. p_position identifies the SDK-provided file offset in the fixture;
-- never derive an identity from query order. GV itself uses its add_files
-- path. Materialize the resolved identity into the local Snap once.
CREATE FUNCTION lake_catalog.gv_view_import_file(p_host regclass,p_source regclass,
    p_path text,p_position name) RETURNS bigint
LANGUAGE plpgsql STRICT SECURITY INVOKER SET search_path = pg_catalog, pg_temp
SET query_dop=1 AS $import$
DECLARE
    v record;
    src text;
    cols text;
    dest text;
    seq_oid regclass;
    first_id bigint;
    last_id bigint;
    cnt bigint;
    valid boolean;
    added bigint;
BEGIN
    PERFORM lake_catalog.gv_view_lock(p_host);
    SELECT s.* INTO v FROM (SELECT 1) probe LEFT JOIN lake_catalog.gv_view_state(p_host) s ON true;
    IF v.ns IS NULL OR v.frozen OR v.blocked OR EXISTS (SELECT 1 FROM lake_catalog._row_range_facts
           WHERE ns=v.ns AND table_name=v.tbl AND file_path=p_path AND end_snapshot IS NULL) THEN
        RAISE EXCEPTION 'invalid GV import state or duplicate source' USING ERRCODE='55000';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext(v.tbl)::bigint);
    PERFORM lake_catalog.lock_host(p_source);
    IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=p_source AND attname=p_position
                   AND attnum>0 AND NOT attisdropped AND atttypid IN ('int4'::regtype,'int8'::regtype))
       OR EXISTS (SELECT 1 FROM pg_attribute a LEFT JOIN pg_attribute b ON b.attrelid=p_source
                  AND b.attname=a.attname AND b.atttypid=a.atttypid AND b.atttypmod=a.atttypmod
                  AND NOT b.attisdropped AND b.attnum>0
                  WHERE a.attrelid=p_host AND a.attnum>0 AND NOT a.attisdropped
                    AND (b.attnum IS NULL OR a.attname=p_position))
       OR EXISTS (SELECT 1 FROM pg_attribute b WHERE b.attrelid=p_source AND b.attnum>0
                    AND NOT b.attisdropped AND b.attname<>p_position AND NOT EXISTS
                   (SELECT 1 FROM pg_attribute a WHERE a.attrelid=p_host AND a.attnum>0
                      AND NOT a.attisdropped AND a.attname=b.attname))
       OR lower(p_position::text) IN ('row_id','_row_id') THEN
        RAISE EXCEPTION 'GV import columns do not match the business view' USING ERRCODE='42804';
    END IF;
    SELECT format('%I.%I',n.nspname,c.relname) INTO src
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=p_source::oid;
    dest := lake_catalog.object_name(p_host,'_snap'||v.gen);
    cols := lake_catalog.gv_view_columns(p_host);
    EXECUTE format('SELECT count(*),count(DISTINCT %I)=count(*) AND min(%I)=0 AND max(%I)=count(*)-1 FROM %s',
                   p_position,p_position,p_position,src) INTO cnt,valid;
    IF cnt=0 OR valid IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'GV import requires unique, contiguous zero-based file offsets' USING ERRCODE='22023';
    END IF;
    seq_oid := lake_catalog.object_name(p_host,'_row_id_seq')::regclass;
    PERFORM lake_catalog.gv_view_watermark(p_host,v.row_floor,v.gen);
    first_id := nextval(seq_oid);
    IF first_id<v.row_floor OR first_id>9223372036854775807-cnt THEN
        RAISE EXCEPTION 'invalid GV row ID sequence' USING ERRCODE='55000';
    END IF;
    last_id := first_id+(cnt-1);
    IF EXISTS (SELECT 1 FROM lake_catalog._row_range_facts
                WHERE ns=v.ns AND table_name=v.tbl AND (end_snapshot IS NULL OR end_snapshot>v.snap)
                  AND first_row_id<=last_id AND row_upper>first_id) THEN
        RAISE EXCEPTION 'overlapping GV file identity range' USING ERRCODE='55000';
    END IF;
    IF cnt>1 THEN PERFORM setval(seq_oid,last_id,true); END IF;
    INSERT INTO lake_catalog._row_range_facts
          (ns,table_name,first_row_id,begin_snapshot,row_upper,file_path,row_offset,has_physical_row_id)
        VALUES(v.ns,v.tbl,first_id,v.snap,last_id+1,p_path,0,false);
    -- Validate the single interval once, not once per row in the batch.
    first_id := lake_catalog.gv_view_row_id(p_host,v.snap,p_path,0);
    IF lake_catalog.gv_view_row_id(p_host,v.snap,p_path,cnt-1)<>last_id THEN
        RAISE EXCEPTION 'incomplete GV file range' USING ERRCODE='55000';
    END IF;
    EXECUTE format('INSERT INTO %s (%s,row_id) SELECT %s,$1+%I::bigint FROM %s',
                   dest,cols,cols,p_position,src) USING first_id;
    GET DIAGNOSTICS added = ROW_COUNT;
    IF added<>cnt THEN
        RAISE EXCEPTION 'incomplete GV import' USING ERRCODE='40001';
    END IF;
    UPDATE lake_catalog.table_flush_sequence SET next_row_id=last_id+1
      WHERE namespace=v.ns AND table_name=v.tbl;
    RETURN added;
END;
$import$;
REVOKE ALL ON FUNCTION lake_catalog.gv_view_row_id(regclass,bigint,text,bigint,bigint),
    lake_catalog.gv_view_import_file(regclass,regclass,text,name) FROM PUBLIC;
