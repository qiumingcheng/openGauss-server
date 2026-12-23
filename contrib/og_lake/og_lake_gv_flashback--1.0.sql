-- Published GV snapshots have a per-table logical ID. Neither the physical
-- suffix nor a DuckLake catalog version is interchangeable with that ID.
-- Keep this extension optional. It adds no hooks to ordinary DML or flush.
\echo Use "CREATE EXTENSION og_lake_gv_flashback" to load this file. \quit

-- A Snap is itself a native lake table. Pin its original data version,
-- not its current contents: later imports or an administrator's UPDATE
-- must not silently rewrite history. A view publishes in one insert at
-- commit. A native host may have several committed compact batches.
CREATE FUNCTION lake_catalog.flashback_scan(p_host regclass,p_snap oid,p_view boolean,
                                          p_id bigint,p_rows bigint)
RETURNS text LANGUAGE plpgsql STRICT VOLATILE SECURITY INVOKER
SET search_path=pg_catalog,pg_temp AS $scan$
DECLARE
    binding record;
    birth bigint;
    version_id bigint;
    declarations text;
BEGIN
    SELECT b.table_id::text AS id, b.table_uuid, srv.srvname, n.nspname AS meta
      INTO STRICT binding FROM og_lake_internal.relation_binding r
      JOIN og_lake_internal.table_binding b ON b.binding_id=r.binding_id AND b.state='active'
      JOIN pg_foreign_table f ON f.ftrelid=r.relation_oid AND f.ftserver=b.server_oid
      JOIN pg_foreign_server srv ON srv.oid=b.server_oid
      JOIN og_lake_internal.catalog_binding cb ON cb.server_oid=b.server_oid
      JOIN pg_namespace n ON n.oid=cb.metadata_schema_oid
     WHERE r.relation_oid=p_snap AND 'binding_mode=create'=ANY(f.ftoptions);
    EXECUTE format('SELECT begin_snapshot FROM %I.ducklake_table
                     WHERE table_id=$1 AND table_uuid=$2 AND end_snapshot IS NULL',binding.meta)
        INTO STRICT birth USING binding.id::bigint,binding.table_uuid;
    IF p_rows=0 THEN
        version_id := birth;
    ELSIF p_view THEN
        -- The first insert is the published image. Refuse gaps before that
        -- point, since the first *surviving* insert could be a later import.
        WITH versions AS (
            SELECT s.snapshot_id AS id,
                   jsonb_exists(s.changes->'inlined_insert',binding.id)
                     OR jsonb_exists(s.changes->'tables_inserted_into',binding.id) AS added
              FROM og_lake.snapshots(binding.srvname) s WHERE s.snapshot_id>=birth
        )
        SELECT CASE WHEN count(*)=max(id)-birth+1 THEN max(id) END INTO version_id
          FROM versions WHERE id<=(SELECT min(id) FROM versions WHERE added);
    ELSE
        -- Native publication validates the exact file set. Use its last
        -- row birth (including bounded compaction), never transaction time.
        EXECUTE format('SELECT CASE WHEN sum(d.record_count)=$1
                               THEN max(coalesce(f.partial_max,f.begin_snapshot)) END
              FROM lake_catalog.datafile d
              JOIN lake_catalog.table_info i ON i.table_uuid=d.table_uuid
              JOIN og_lake_internal.gv_binding b ON b.table_id=i.id
              JOIN %1$I.ducklake_data_file f ON f.table_id=$2 AND d.record_count=f.record_count
                    AND d.file_size_in_bytes=f.file_size_bytes
              JOIN %1$I.ducklake_table t ON t.table_id=f.table_id AND t.end_snapshot IS NULL
              JOIN %1$I.ducklake_schema n ON n.schema_id=t.schema_id AND n.end_snapshot IS NULL
             WHERE b.host_oid=$3 AND d.snapshot_id=$4 AND d.file_path=n.path||t.path||f.path',binding.meta)
            INTO version_id USING p_rows,binding.id::bigint,p_host::oid,p_id;
    END IF;
    IF version_id IS NULL THEN
        RAISE EXCEPTION 'missing or inconsistent GV snapshot history' USING ERRCODE='55000';
    END IF;
    SELECT string_agg(format('%I %s',attname,format_type(atttypid,atttypmod)),', ' ORDER BY attnum)
      INTO declarations FROM pg_attribute WHERE attrelid=p_host AND attnum>0 AND NOT attisdropped;
    RETURN format('og_lake.time_travel(%s::oid::regclass,%s::bigint) AS original(%s,row_id bigint)',
                  p_snap,version_id,declarations);
END;
$scan$;

-- Re-check the private carriers under the cutover locks. Names alone are
-- insufficient: a same-name replacement is not part of the stored view.
CREATE FUNCTION lake_catalog.flashback_members(p_host regclass,p_inner text,p_delta text,p_del text,p_snap oid)
RETURNS void LANGUAGE plpgsql VOLATILE SECURITY INVOKER SET search_path=pg_catalog,pg_temp AS $members$
DECLARE
    dt oid := lake_catalog.private_oid(p_delta);
    del oid := lake_catalog.private_oid(p_del);
    iv oid;
    member oid;
BEGIN
    IF p_inner IS NOT NULL THEN
        SELECT c.oid INTO iv FROM pg_class h JOIN pg_class c ON c.relnamespace=h.relnamespace
          WHERE h.oid=p_host AND c.relname=p_inner AND c.relkind='v' AND c.relowner=h.relowner;
        IF EXISTS (
            SELECT 1 FROM (
                SELECT iv AS view_oid, unnest(ARRAY[dt,del,p_snap]) AS member_oid
                UNION ALL
                SELECT p_host::oid,unnest(CASE WHEN p_inner=(SELECT relname::text||'_inner'
                    FROM pg_class WHERE oid=p_host) THEN ARRAY[iv] ELSE ARRAY[dt,del,p_snap] END)
            ) required WHERE NOT EXISTS (
                SELECT 1 FROM pg_rewrite w JOIN pg_depend d ON d.objid=w.oid
                 WHERE w.ev_class=required.view_oid AND w.ev_type='1'
                   AND d.classid='pg_rewrite'::regclass AND d.refclassid='pg_class'::regclass
                   AND d.refobjid=required.member_oid)) THEN
            RAISE EXCEPTION 'GV view dependencies changed' USING ERRCODE='55000';
        END IF;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_class c WHERE c.oid IN (dt,del)
                 AND (c.relhastriggers OR c.relhasrules OR c.relhassubclass OR c.relchecks<>0
                      OR c.relpersistence<>'p'))
       OR EXISTS (SELECT 1 FROM pg_constraint WHERE confrelid IN (dt,del))
       OR EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid IN (dt,del) AND attnum>0 AND attacl IS NOT NULL) THEN
        RAISE EXCEPTION 'unsafe GV private storage' USING ERRCODE='55000';
    END IF;
    FOR member IN SELECT unnest(ARRAY[dt,del,p_snap]) LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=member AND attnum>0
                       AND attname='row_id' AND atttypid='int8'::regtype AND attnotnull AND NOT attisdropped)
           OR (SELECT count(*) FROM pg_attribute WHERE attrelid=member AND attnum>0)
                <>1+(CASE WHEN member=del THEN 0 ELSE (SELECT relnatts FROM pg_class WHERE oid=p_host) END)
           OR (member<>del AND EXISTS (
                SELECT 1 FROM pg_attribute a LEFT JOIN pg_attribute b
                  ON b.attrelid=member AND b.attnum>0 AND b.attname=a.attname AND NOT b.attisdropped
                 WHERE a.attrelid=p_host AND a.attnum>0 AND (a.attisdropped OR b.attnum IS NULL OR
                       a.atttypid<>b.atttypid OR a.atttypmod<>b.atttypmod OR a.attcollation<>b.attcollation))) THEN
            RAISE EXCEPTION 'GV storage columns changed' USING ERRCODE='55000';
        END IF;
    END LOOP;
END;
$members$;

CREATE FUNCTION lake_catalog.flashback_source(p_host regclass, p_id bigint, p_at timestamptz,
                                             p_write boolean)
RETURNS TABLE (chosen bigint, source_sql text, expected bigint, columns_sql text,
               head_name text, delta_name text, delete_name text, next_id bigint)
LANGUAGE plpgsql VOLATILE SECURITY INVOKER SET search_path=pg_catalog,pg_temp AS $source$
DECLARE
    is_view boolean;
    v record;
    point record;
    head_oid oid;
    source_oid oid;
    seq_name text;
    host_name text;
    current_gen bigint;
    snap_name text;
    inner_name text;
    unsafe boolean;
BEGIN
    IF p_host IS NULL OR p_write IS NULL OR (p_id IS NULL)=(p_at IS NULL)
       OR p_id<1 OR NOT isfinite(p_at) OR p_at>clock_timestamp() THEN
        RAISE EXCEPTION 'invalid flashback point' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'GV flashback requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_extension e JOIN pg_roles r ON r.oid=e.extowner
                    WHERE e.extname='og_lake_gv' AND e.extversion='1.1'
                      AND r.rolname=current_user AND (r.rolsuper OR r.rolsystemadmin)) THEN
        RAISE EXCEPTION 'GV flashback requires the extension administrator' USING ERRCODE='42501';
    END IF;
    SELECT c.relkind='v' INTO is_view FROM pg_class c WHERE c.oid=p_host;
    IF NOT EXISTS (SELECT 1 FROM pg_class c JOIN pg_roles r ON r.oid=c.relowner
                    WHERE c.oid=p_host AND r.rolname=current_user AND c.relkind IN ('f','v')) THEN
        RAISE EXCEPTION 'expected an owned GV table or view' USING ERRCODE='42809';
    END IF;
    host_name := lake_catalog.object_name(p_host,'');
    IF is_view THEN
        IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname='og_lake_gv_view') THEN
            RAISE EXCEPTION 'not a GV lake view' USING ERRCODE='42809';
        END IF;
        IF p_write THEN
            PERFORM lake_catalog.gv_view_lock(p_host);
        END IF;
    ELSE
        PERFORM lake_catalog.require_gv_admin(p_host);
        IF p_write THEN
            PERFORM lake_catalog.lock_host(p_host);
        END IF;
    END IF;
    -- A zero-row read takes AccessShareLock without reading payloads. Look
    -- up the binding *after* waiting for an in-flight switch to commit.
    IF NOT p_write THEN
        EXECUTE format('SELECT 1 FROM %s LIMIT 0',host_name);
    END IF;
    IF host_name::regclass::oid<>p_host::oid THEN
        RAISE EXCEPTION 'GV host changed' USING ERRCODE='40001';
    END IF;
    IF is_view THEN
        SELECT s.* INTO v FROM (SELECT 1) probe LEFT JOIN lake_catalog.gv_view_state(p_host) s ON true;
        inner_name := v.inner_name;
    ELSE
        SELECT t.namespace AS ns,t.table_name AS tbl,t.id AS tid,t.current_schema_id AS ver,
               b.generation AS gen,t.current_snapshot_id AS snap,b.frozen_oid IS NOT NULL AS frozen,
               t.read_only AS blocked,g.next_row_id AS row_floor,
               b.active_oid,b.delete_oid,b.snap_oid,b.sequence_oid
          INTO v FROM og_lake_internal.gv_binding b
          JOIN lake_catalog.table_info t ON t.id=b.table_id
          JOIN lake_catalog.table_flush_sequence g ON g.namespace=t.namespace AND g.table_name=t.table_name
          JOIN lake_catalog.flush_state f ON f.namespace=t.namespace AND f.table_name=t.table_name
          JOIN lake_catalog.lake_table_status s ON s.namespace=t.namespace AND s.tablename=t.table_name
          JOIN og_lake_internal.relation_binding r ON r.relation_oid=b.host_oid
          JOIN og_lake_internal.table_binding x ON x.binding_id=r.binding_id AND x.table_uuid::text=t.table_uuid
         WHERE b.host_oid=p_host AND NOT s.is_deleted AND s.owner=current_user
           AND format('%I.%I',t.namespace,t.table_name)=host_name
           AND g.current_suffix_n=b.generation AND g.current_snapshot_id=t.current_snapshot_id
           AND f.snapshot_id=t.current_snapshot_id AND
              ((f.flush_status='idle' AND b.frozen_oid IS NULL AND b.candidate_oid IS NULL)
                OR (f.flush_status='running' AND b.frozen_oid IS NOT NULL))
           AND b.generation=t.current_snapshot_id+CASE WHEN b.frozen_oid IS NULL THEN 0 ELSE 1 END;
    END IF;
    IF v.tid IS NULL OR (p_write AND (v.frozen OR v.blocked)) OR EXISTS
          (SELECT 1 FROM lake_catalog._file_staging WHERE namespace=v.ns AND table_name=v.tbl) THEN
        RAISE EXCEPTION 'missing or busy GV binding, read-only table or pending import' USING ERRCODE='55000';
    END IF;
    SELECT m.* INTO point FROM (SELECT 1) probe LEFT JOIN (
      SELECT s.snapshot_id,s.sequence_number,s.schema_id,(s.summary->>'relation_oid')::oid AS rel,
           (s.summary->>'rows')::bigint AS nrows
      FROM lake_catalog.snapshot s
     WHERE s.table_id=v.tid AND s.snapshot_id<=v.snap
       AND (s.snapshot_id=p_id OR s.timestamp_ms<=floor(extract(epoch FROM p_at)*1000)::bigint)
     ORDER BY s.timestamp_ms DESC,s.snapshot_id DESC LIMIT 1) m ON true;
    IF point.snapshot_id IS NULL THEN
        RAISE EXCEPTION 'no published GV snapshot at the requested point' USING ERRCODE='22023';
    END IF;
    IF point.schema_id<>v.ver THEN
        RAISE EXCEPTION 'cannot flash back across a GV schema change' USING ERRCODE='0A000';
    END IF;
    chosen := point.snapshot_id;
    expected := point.nrows;
    source_oid := point.rel;
    current_gen := v.gen-CASE WHEN v.frozen THEN 1 ELSE 0 END;
    IF source_oid IS NULL OR expected IS NULL OR expected<0 OR point.sequence_number NOT BETWEEN 1 AND current_gen THEN
        RAISE EXCEPTION 'missing GV snapshot identity or row count' USING ERRCODE='55000';
    END IF;
    snap_name := lake_catalog.generation_object(p_host,source_oid,'_snap'||point.sequence_number,'f');
    SELECT string_agg(quote_ident(attname::text),', ' ORDER BY attnum) INTO columns_sql
      FROM pg_attribute WHERE attrelid=p_host AND attnum>0 AND NOT attisdropped;
    IF p_write THEN
        SELECT (s.summary->>'relation_oid')::oid INTO head_oid FROM lake_catalog.snapshot s
          WHERE s.table_id=v.tid AND s.snapshot_id=v.snap AND s.sequence_number=current_gen;
        head_name := lake_catalog.generation_object(p_host,head_oid,'_snap'||current_gen,'f');
        delta_name := lake_catalog.object_name(p_host,'_dt'||v.gen);
        delete_name := lake_catalog.object_name(p_host,'_del'||v.gen);
        seq_name := lake_catalog.object_name(p_host,'_row_id_seq');
        EXECUTE format('LOCK TABLE %s,%s IN ACCESS EXCLUSIVE MODE',delta_name,delete_name);
        IF NOT is_view THEN
            IF (head_oid,delta_name::regclass::oid,delete_name::regclass::oid,seq_name::regclass::oid)
                IS DISTINCT FROM (v.snap_oid,v.active_oid,v.delete_oid,v.sequence_oid) THEN
                RAISE EXCEPTION 'GV storage was replaced' USING ERRCODE='55000';
            END IF;
        END IF;
        PERFORM lake_catalog.generation_object(p_host,delta_name::regclass::oid,'_dt'||v.gen,'r');
        PERFORM lake_catalog.generation_object(p_host,delete_name::regclass::oid,'_del'||v.gen,'r');
        PERFORM lake_catalog.generation_object(p_host,seq_name::regclass::oid,'_row_id_seq','S');
        PERFORM lake_catalog.lock_host(head_oid::regclass);
        PERFORM lake_catalog.flashback_members(p_host,inner_name,delta_name,delete_name,head_oid);
        IF is_view THEN
            next_id := lake_catalog.gv_view_watermark(p_host,v.row_floor,v.gen);
        ELSE
            EXECUTE format('SELECT CASE WHEN is_called THEN last_value+increment_by ELSE last_value END
                              FROM %s WHERE NOT is_cycled AND increment_by>0 AND cache_value=1',seq_name) INTO next_id;
            EXECUTE format('SELECT EXISTS(SELECT 1 FROM %s WHERE row_id>=$1)',delta_name)
                INTO unsafe USING next_id;
            IF next_id IS NULL OR next_id<v.row_floor OR unsafe THEN
                RAISE EXCEPTION 'invalid GV row ID watermark' USING ERRCODE='55000';
            END IF;
        END IF;
    END IF;
    EXECUTE format('SELECT 1 FROM %s LIMIT 0',snap_name);
    IF snap_name::regclass::oid<>source_oid OR (p_write AND head_name::regclass::oid<>head_oid) THEN
        RAISE EXCEPTION 'GV snapshot changed' USING ERRCODE='40001';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid=p_host AND a.attnum>0
                  AND (a.attisdropped OR a.attname IN ('row_id','_row_id'))) THEN
        RAISE EXCEPTION 'invalid GV business layout' USING ERRCODE='55000';
    END IF;
    source_sql := lake_catalog.flashback_scan(p_host,source_oid,is_view,chosen,expected);
    RETURN NEXT;
EXCEPTION WHEN NO_DATA_FOUND THEN
    RAISE EXCEPTION 'GV flashback binding or snapshot is no longer available' USING ERRCODE='55000';
END;
$source$;

-- Keep the business projection and the caller's AS (...) descriptor, as
-- with og_lake.time_travel. Never expose the physical row_id to the caller.
CREATE FUNCTION lake_catalog.flashback_query(p_host regclass, p_id bigint)
RETURNS SETOF record LANGUAGE plpgsql VOLATILE STRICT SECURITY INVOKER
SET search_path=pg_catalog,pg_temp SET query_dop=1 AS $query$
DECLARE
    v record;
    n bigint;
BEGIN
    SELECT * INTO STRICT v FROM lake_catalog.flashback_source(p_host,p_id,NULL,false);
    RETURN QUERY EXECUTE format('SELECT %s FROM %s',v.columns_sql,v.source_sql);
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n<>v.expected THEN
        RAISE EXCEPTION 'GV snapshot row count changed' USING ERRCODE='55000';
    END IF;
END;
$query$;

CREATE FUNCTION lake_catalog.flashback_query(p_host regclass, p_at timestamptz)
RETURNS SETOF record LANGUAGE plpgsql VOLATILE STRICT SECURITY INVOKER
SET search_path=pg_catalog,pg_temp SET query_dop=1 AS $query$
DECLARE
    v record;
    n bigint;
BEGIN
    SELECT * INTO STRICT v FROM lake_catalog.flashback_source(p_host,NULL,p_at,false);
    RETURN QUERY EXECUTE format('SELECT %s FROM %s',v.columns_sql,v.source_sql);
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n<>v.expected THEN
        RAISE EXCEPTION 'GV snapshot row count changed' USING ERRCODE='55000';
    END IF;
END;
$query$;

-- Restore by replacing the active overlay. Do not renumber rows, rewind
-- the sequence, change the catalog head, or rewrite a published file.
CREATE FUNCTION lake_catalog.flashback_apply(p_host regclass,p_id bigint,p_at timestamptz)
RETURNS bigint LANGUAGE plpgsql VOLATILE SECURITY INVOKER
SET search_path=pg_catalog,pg_temp SET query_dop=1 AS $apply$
DECLARE
    v record;
    valid boolean;
    diff_sql text;
BEGIN
    SELECT * INTO STRICT v FROM lake_catalog.flashback_source(p_host,p_id,p_at,true);
    EXECUTE format('DELETE FROM ONLY %s',v.delta_name);
    EXECUTE format('DELETE FROM ONLY %s',v.delete_name);
    -- Read each side once. The transaction also rolls back both DELETEs
    -- on any error, including a failed count or row-identity check.
    -- Comparing the binary record avoids hash collisions and preserves
    -- differences such as signed zero. Even a changed head Snap (e.g. an
    -- import) is compared with the committed historical image.
    diff_sql := format('WITH prior AS (SELECT %s,row_id FROM %s),
        present AS (SELECT %s,row_id FROM %s),
        checked AS (
            SELECT count(*)=$1 AND count(DISTINCT row_id)=count(*)
                   AND coalesce(min(row_id)>=0 AND max(row_id)<$2,true) AS ok FROM prior
            UNION ALL
            SELECT count(DISTINCT row_id)=count(*)
                   AND coalesce(min(row_id)>=0 AND max(row_id)<$2,true) FROM present
        ), changed AS (
            SELECT h.row_id AS old_id,c.row_id AS new_id
              FROM prior h FULL JOIN present c ON c.row_id=h.row_id
             WHERE record_send(h.*) IS DISTINCT FROM record_send(c.*)
        ), masked AS (
            INSERT INTO %s(row_id) SELECT new_id FROM changed WHERE new_id IS NOT NULL
        ), copied AS (
            INSERT INTO %s(%s,row_id) SELECT h.*
              FROM prior h JOIN changed d ON h.row_id=d.old_id
        )
        SELECT bool_and(ok) FROM checked',
        v.columns_sql,v.source_sql,v.columns_sql,v.head_name,v.delete_name,
        v.delta_name,v.columns_sql);
    EXECUTE diff_sql INTO STRICT valid USING v.expected,v.next_id;
    IF valid IS DISTINCT FROM true THEN
        RAISE EXCEPTION 'invalid GV snapshot row count or row IDs' USING ERRCODE='55000';
    END IF;
    RETURN v.chosen;
END;
$apply$;

CREATE FUNCTION lake_catalog.flashback_table(regclass,bigint) RETURNS bigint
LANGUAGE sql VOLATILE STRICT SECURITY INVOKER SET search_path=pg_catalog,pg_temp
AS 'SELECT lake_catalog.flashback_apply($1,$2,NULL)';
CREATE FUNCTION lake_catalog.flashback_table(regclass,timestamptz) RETURNS bigint
LANGUAGE sql VOLATILE STRICT SECURITY INVOKER SET search_path=pg_catalog,pg_temp
AS 'SELECT lake_catalog.flashback_apply($1,NULL,$2)';

REVOKE ALL ON FUNCTION lake_catalog.flashback_members(regclass,text,text,text,oid),
    lake_catalog.flashback_scan(regclass,oid,boolean,bigint,bigint),
    lake_catalog.flashback_source(regclass,bigint,timestamptz,boolean),
    lake_catalog.flashback_apply(regclass,bigint,timestamptz),
    lake_catalog.flashback_query(regclass,bigint),lake_catalog.flashback_query(regclass,timestamptz),
    lake_catalog.flashback_table(regclass,bigint),lake_catalog.flashback_table(regclass,timestamptz)
    FROM PUBLIC;
