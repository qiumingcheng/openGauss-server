-- Keep existing GV objects, grants and in-flight batches intact.
CREATE FUNCTION lake_catalog.stage_candidate(regclass) RETURNS bigint
AS 'MODULE_PATHNAME', 'og_lake_gv_stage_candidate' LANGUAGE C STRICT VOLATILE NOT FENCED
SET search_path = pg_catalog, pg_temp SET query_dop = 1;
REVOKE ALL ON FUNCTION lake_catalog.stage_candidate(regclass) FROM PUBLIC;

-- Build a single sorted candidate from the immutable inputs only. Changes made
-- after freeze belong to the new active generation, including its deletions.
-- An optional positive limit bounds each transaction. Return -1 when a
-- further committed step is needed, otherwise return the total row count.
CREATE OR REPLACE FUNCTION lake_catalog.compact(p_host regclass, p_limit int DEFAULT 0) RETURNS bigint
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
    -- The streamed file and the progress row are published by the same
    -- transaction. NULL selects the original journalled, resumable path.
    IF p_limit=0 AND v.stage='freeze' THEN
        v_count := lake_catalog.stage_candidate(p_host);
        IF v_count IS NOT NULL THEN
            RETURN v_count;
        END IF;
    END IF;
    v_dt := lake_catalog.generation_object(p_host,v.frozen_oid,'_dt'||(v.generation-1),'r');
    v_del := lake_catalog.generation_object(p_host,v.frozen_delete_oid,'_del'||(v.generation-1),'r');
    v_snap := lake_catalog.generation_object(p_host,v.snap_oid,'_snap'||(v.generation-1),'f');
    v_candidate := lake_catalog.generation_object(p_host,v.candidate_oid,'_snap'||v.generation,'f');
    IF v.stage='freeze' THEN
        EXECUTE format('SELECT count(*) FROM %s',v_dt) INTO v_delta;
    ELSE
        v_delta := v.delta_rows;
    END IF;
    -- The candidate and this progress marker commit together. Re-read its
    -- greatest physical id before resuming; deletes and aborted sequences
    -- can leave gaps, so the row count is not a valid resume key.
    EXECUTE format('SELECT count(*),coalesce(max(row_id),-1) FROM %s',v_candidate)
        INTO v_before,v_after;
    v_previous := CASE WHEN v.stage='freeze' THEN 0 ELSE v.copied END;
    IF v_before IS DISTINCT FROM v_previous THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV candidate differs from saved progress';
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

-- Resolve only a transaction-local GV host when CREATE has not committed
-- its native metadata yet. Existing hosts must retain their permanent UUID.
CREATE FUNCTION lake_catalog.pending_host_uuid(regclass) RETURNS text
AS 'MODULE_PATHNAME', 'og_lake_gv_pending_uuid' LANGUAGE C STRICT VOLATILE NOT FENCED;
REVOKE ALL ON FUNCTION lake_catalog.pending_host_uuid(regclass) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lake_catalog.require_gv_admin(p_host regclass) RETURNS void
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
        LEFT JOIN og_lake_internal.relation_binding AS r ON r.relation_oid = c.oid
        LEFT JOIN og_lake_internal.table_binding AS b ON b.binding_id = r.binding_id AND b.server_oid = f.ftserver
        JOIN og_lake_internal.catalog_binding AS cb ON cb.server_oid = f.ftserver
        WHERE c.oid = p_host::oid AND c.relkind = 'f' AND c.relpersistence = 'p'
          AND c.relowner = v_admin AND w.fdwname = 'og_lake_fdw'
          AND 'binding_mode=gv' = ANY (f.ftoptions)
          AND NOT cb.read_only AND (
               (b.state = 'active' AND b.object_kind = 'relation' AND NOT b.read_only)
               OR (r.binding_id IS NULL AND lake_catalog.pending_host_uuid(p_host) IS NOT NULL))
    ) THEN
        RAISE EXCEPTION 'expected a writable GV host and schema owned by the administrator'
            USING ERRCODE = '42809';
    END IF;
END;
$gv$;

CREATE OR REPLACE FUNCTION lake_catalog.register_table(p_host regclass) RETURNS void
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

    SELECT n.nspname::text, c.relname::text,
           coalesce(t.table_uuid::text, lake_catalog.pending_host_uuid(p_host)), cb.data_root
      INTO STRICT v_ns, v_name, v_uuid, v_root
      FROM pg_catalog.pg_class AS c
      JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
      JOIN pg_catalog.pg_foreign_table AS f ON f.ftrelid = c.oid
      LEFT JOIN og_lake_internal.relation_binding AS r ON r.relation_oid = c.oid
      LEFT JOIN og_lake_internal.table_binding AS t ON t.binding_id = r.binding_id
      JOIN og_lake_internal.catalog_binding AS cb ON cb.server_oid = f.ftserver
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

-- Resolve the candidate under the same maintenance lock as compact/publish.
-- A streamed file and its progress marker commit together. For an older
-- progress row or bounded compaction, keep the normal native flush.
CREATE FUNCTION lake_catalog.flush_candidate(p_host regclass) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY INVOKER
SET search_path = pg_catalog, pg_temp AS $gv_flush_candidate$
DECLARE
    v record;
BEGIN
    PERFORM lake_catalog.require_gv_admin(p_host);
    PERFORM lake_catalog.prepare_publish(p_host);
    BEGIN
        SELECT b.candidate_oid,b.generation,s.stage_detail->>'direct_file' AS direct_file INTO v
          FROM og_lake_internal.gv_binding b JOIN lake_catalog.table_info t ON t.id=b.table_id
               JOIN lake_catalog.flush_state s ON s.namespace=t.namespace AND s.table_name=t.table_name
         WHERE b.host_oid=p_host AND b.frozen_oid IS NOT NULL AND b.candidate_oid IS NOT NULL
           AND NOT t.read_only AND t.current_snapshot_id=b.generation-1
           AND s.snapshot_id=t.current_snapshot_id AND s.flush_status='running' AND s.stage='compact';
    EXCEPTION WHEN NO_DATA_FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV flush requires a compacted generation';
    END;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV flush requires a compacted generation';
    END IF;
    PERFORM lake_catalog.generation_object(p_host,v.candidate_oid,'_snap'||v.generation,'f');
    IF v.direct_file='true' THEN
        -- A hint to avoid a redundant flush only. Publication always
        -- reopens the candidate and verifies the entire file coverage.
        RETURN false;
    END IF;
    PERFORM og_lake.flush(v.candidate_oid::regclass);
    RETURN true;
END;
$gv_flush_candidate$;
REVOKE ALL ON FUNCTION lake_catalog.flush_candidate(regclass) FROM PUBLIC;

CREATE OR REPLACE FUNCTION lake_catalog.publish(p_host regclass) RETURNS bigint
LANGUAGE plpgsql VOLATILE STRICT SECURITY INVOKER
SET search_path = pg_catalog, pg_temp SET query_dop = 1 AS $gv_publish$
DECLARE
    v record;
    v_candidate text;
    v_dt text;
    v_del text;
    v_seq text;
    v_next bigint;
    v_path text;
    v_file_rows bigint;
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

    -- One locked scan supplies the exact file sizes, physical row offsets
    -- and row IDs. candidate_ranges rejects deletes, inline tails, empty
    -- files and any gap in coverage before returning a single range.
    UPDATE lake_catalog._row_range_facts SET end_snapshot=v.generation
     WHERE ns=v.ns AND table_name=v.tbl AND end_snapshot IS NULL;
    WITH runs AS (
        SELECT * FROM lake_catalog.candidate_ranges(v.candidate_oid::regclass)
    ), saved_ranges AS (
        INSERT INTO lake_catalog._row_range_facts
            (ns,table_name,first_row_id,begin_snapshot,row_upper,file_path,row_offset,has_physical_row_id)
        SELECT v.ns,v.tbl,r.first_row_id,v.generation,r.row_upper,r.file_path,r.row_offset,true
          FROM runs r RETURNING first_row_id,row_upper
    ), saved_files AS (
        -- The first physical row is not necessarily the smallest row_id.
        INSERT INTO lake_catalog.datafile
            (table_name,table_uuid,snapshot_id,file_path,spec_id,record_count,file_size_in_bytes,first_row_id)
        SELECT v.ns||'/'||v.tbl,v.table_uuid,v.generation,r.file_path,v.default_spec_id,
               r.record_count,r.file_bytes,r.first_row_id
          FROM runs r WHERE r.row_offset=0 RETURNING record_count,file_path
    )
    SELECT coalesce(sum(row_upper-first_row_id),0),
           count(CASE WHEN previous_upper>first_row_id THEN 1 END),
           (SELECT coalesce(sum(record_count),0) FROM saved_files),
           (SELECT CASE WHEN count(*)=1 THEN min(file_path) END FROM saved_files)
      INTO v_count,v_overlaps,v_file_rows,v_path
      FROM (SELECT first_row_id,row_upper,lag(row_upper) OVER (ORDER BY first_row_id) AS previous_upper
              FROM saved_ranges) ranges;
    IF v.expected IS NULL OR v.expected<0 OR v_overlaps<>0
       OR v_count<>v.expected OR v_file_rows<>v.expected THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='GV candidate has inconsistent file or row coverage';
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
