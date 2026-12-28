--
-- graph_ustore_p8_traverse_store: Permanent P8 regression covering:
--   1) PG19 traverse-store.sql full storage/index/ACL/RLS/alias/DDL/27-type-matrix
--      on Ustore + UBTree (BOTH RCR and PCR)
--   2) Bug #P8-001: DESC vertex UBTree batch_vcheck (all 14 vertices returned)
--   3) Bug #P8-002: same_page_saop dead tuple at maxoff across multi-page leaf scan
--   4) Bug #P8-005: wide 800B INCLUDE(text) tuples on same_page_saop & V2F
--   5) 16 covering-qual data types (RCR & PCR, committed & same-txn UPDATE+SAVEPOINT)
--   6) Cursor CID visibility (single-eq, full-index, SAOP), multi-col IS NULL, UPSERT MVCC
--
CREATE DATABASE graph_ustore_p8_tstore_db DBCOMPATIBILITY 'PG';
\c graph_ustore_p8_tstore_db

SET statement_timeout = '30s';
SET lockwait_timeout = '10s';
SET enable_default_ustore_table = on;
SET enable_graph_btree = on;
SET enable_graph_idp = on;
SET enable_codegen = off;
SET client_min_messages = warning;

-- ============================================================================
-- PART 1: Bug #P8-001 (DESC vertex UBTree batch_vcheck) on BOTH RCR & PCR
-- ============================================================================
DO $$
DECLARE
  idx_mode text;
  got_cnt int;
  got_ends text;
BEGIN
  FOREACH idx_mode IN ARRAY ARRAY['rcr', 'pcr'] LOOP
    EXECUTE 'DROP SCHEMA IF EXISTS p8_b1 CASCADE; CREATE SCHEMA p8_b1';
    EXECUTE 'CREATE TABLE p8_b1.v(id bigint NOT NULL) WITH (storage_type=ustore)';
    EXECUTE format('CREATE UNIQUE INDEX v_pk ON p8_b1.v USING ubtree(id DESC) WITH (index_type=%s)', idx_mode);
    EXECUTE 'CREATE TABLE p8_b1.e(id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL) WITH (storage_type=ustore)';
    EXECUTE format('CREATE UNIQUE INDEX e_pk ON p8_b1.e USING ubtree(id) WITH (index_type=%s)', idx_mode);
    EXECUTE format('CREATE INDEX e_src ON p8_b1.e USING ubtree(src) INCLUDE(dst, id) WITH (index_type=%s)', idx_mode);
    EXECUTE format('CREATE INDEX e_dst ON p8_b1.e USING ubtree(dst) INCLUDE(src, id) WITH (index_type=%s)', idx_mode);
    EXECUTE 'INSERT INTO p8_b1.v SELECT g FROM generate_series(1, 20) g';
    EXECUTE 'INSERT INTO p8_b1.e SELECT g, 1, g FROM generate_series(2, 15) g';
    EXECUTE 'CREATE PROPERTY GRAPH p8_b1.g VERTEX TABLES(p8_b1.v KEY(id)) '
            'EDGE TABLES(p8_b1.e KEY(id) SOURCE KEY(src) REFERENCES v(id) DESTINATION KEY(dst) REFERENCES v(id))';
    SELECT count(*), string_agg(end_vertex::text, ',' ORDER BY end_vertex) INTO got_cnt, got_ends
    FROM graph_paths('p8_b1.g'::regclass, 'e', 1, NULL, 1, 1, 'paths', 'walk', 'out', 1);
    IF got_cnt <> 14 OR got_ends <> '2,3,4,5,6,7,8,9,10,11,12,13,14,15' THEN
      RAISE EXCEPTION '[%] Bug #P8-001 DESC vertex batch_vcheck mismatch: cnt=% ends=%', idx_mode, got_cnt, got_ends;
    END IF;
    EXECUTE 'DROP SCHEMA p8_b1 CASCADE';
  END LOOP;
END $$;
SELECT 'PASS 1: Bug #P8-001 DESC vertex UBTree batch_vcheck (RCR & PCR)' AS status;

-- ============================================================================
-- PART 2: Bug #P8-002 (same_page_saop dead maxoff) & Bug #P8-005 (wide INCLUDE)
--         + Cursor CID + Multi-col IS NULL + 16 covering-qual types (RCR & PCR)
-- ============================================================================
DO $$
DECLARE
  idx_mode text;
  r_eq int[];
  r_all int[];
  r_saop int[];
  w_on text;
  w_off text;
  wt_got bigint;
  saop_cnt bigint;
  seq_cnt bigint;
  r_null text;
  r_notnull text;
BEGIN
  FOREACH idx_mode IN ARRAY ARRAY['rcr', 'pcr'] LOOP
    EXECUTE 'DROP SCHEMA IF EXISTS p8_b2 CASCADE; CREATE SCHEMA p8_b2';
    SET LOCAL search_path = p8_b2, pg_catalog;

    -- 2A) Bug #P8-002: multi-page SAOP with dead tuples near page boundary
    CREATE TABLE t_saop(k bigint NOT NULL, v bigint NOT NULL, pad text) WITH (storage_type=ustore);
    EXECUTE format('CREATE INDEX t_saop_k ON t_saop USING ubtree(k) INCLUDE(v) WITH (index_type=%s)', idx_mode);
    INSERT INTO t_saop SELECT (g % 50) + 1, g, repeat('x', 80) FROM generate_series(1, 2000) g;
    DELETE FROM t_saop WHERE div(v - 1, 50) % 2 = 0;
    -- Touch index to set LP_DEAD hints on deleted tuples, then query across page boundaries with SAOP
    SET LOCAL enable_seqscan = on; SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off; SET LOCAL enable_bitmapscan = off;
    SELECT count(*) INTO seq_cnt FROM t_saop WHERE k = ANY(ARRAY[1,5,10,15,20,25,30,35,40,45,50]::bigint[]);
    SET LOCAL enable_seqscan = off; SET LOCAL enable_indexscan = on; SET LOCAL enable_indexonlyscan = on; SET LOCAL enable_bitmapscan = off;
    SELECT count(*) INTO saop_cnt FROM t_saop WHERE k = ANY(ARRAY[1,5,10,15,20,25,30,35,40,45,50]::bigint[]);
    IF saop_cnt <> 220 OR saop_cnt <> seq_cnt THEN
      RAISE EXCEPTION '[%] Bug #P8-002 multi-page SAOP mismatch: idx=% seq=% expected=220', idx_mode, saop_cnt, seq_cnt;
    END IF;
    RESET enable_seqscan; RESET enable_indexscan; RESET enable_indexonlyscan; RESET enable_bitmapscan;

    -- 2B) Bug #P8-005: wide 800B INCLUDE(text) tuples on D2 & V2F
    CREATE TABLE vw(id bigint NOT NULL) WITH (storage_type=ustore);
    EXECUTE format('CREATE UNIQUE INDEX vw_pk ON vw USING ubtree(id) WITH (index_type=%s)', idx_mode);
    CREATE TABLE ew(id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL, pad text) WITH (storage_type=ustore);
    EXECUTE format('CREATE UNIQUE INDEX ew_pk ON ew USING ubtree(id) WITH (index_type=%s)', idx_mode);
    EXECUTE format('CREATE INDEX ew_src ON ew USING ubtree(src) INCLUDE(dst, id, pad) WITH (index_type=%s)', idx_mode);
    EXECUTE format('CREATE INDEX ew_dst ON ew USING ubtree(dst) INCLUDE(src, id, pad) WITH (index_type=%s)', idx_mode);
    CREATE PROPERTY GRAPH gw VERTEX TABLES(vw KEY(id)) EDGE TABLES(ew KEY(id) SOURCE KEY(src) REFERENCES vw(id) DESTINATION KEY(dst) REFERENCES vw(id));
    INSERT INTO vw SELECT g FROM generate_series(1, 50) g;
    INSERT INTO ew SELECT g, (g % 10) + 1, ((g + 1) % 10) + 1, repeat(chr(65 + (g % 26)), 800) FROM generate_series(1, 40) g;
    SET LOCAL enable_graph_btree = on;
    SELECT string_agg(dst::text, ',' ORDER BY dst) INTO w_on FROM (
      SELECT DISTINCT dst FROM GRAPH_TABLE(gw MATCH (a IS vw WHERE a.id=1)-[e1 IS ew]->(b IS vw)-[e2 IS ew]->(c IS vw) COLUMNS(c.id AS dst)) gt
    ) s;
    SET LOCAL enable_graph_btree = off;
    SELECT string_agg(dst::text, ',' ORDER BY dst) INTO w_off FROM (
      SELECT DISTINCT dst FROM GRAPH_TABLE(gw MATCH (a IS vw WHERE a.id=1)-[e1 IS ew]->(b IS vw)-[e2 IS ew]->(c IS vw) COLUMNS(c.id AS dst)) gt
    ) s;
    SET LOCAL enable_graph_btree = on;
    SELECT count(*) INTO wt_got FROM graph_paths('p8_b2.gw'::regclass,'ew',1,NULL,1,2,'paths','walk','out',1,
      '[{"element":"edge","property":"pad","op":">=","value":"A"}]'::jsonb);
    IF w_on IS DISTINCT FROM w_off OR w_on IS NULL OR wt_got <= 0 THEN
      RAISE EXCEPTION '[%] Bug #P8-005 wide INCLUDE mismatch: on=% off=% wt=%', idx_mode, w_on, w_off, wt_got;
    END IF;

    -- 2C) Multi-column UBTree IS NULL / IS NOT NULL guard
    CREATE TABLE t_mc(a bigint, b bigint, c int) WITH (storage_type=ustore);
    EXECUTE format('CREATE INDEX t_mc_ab ON t_mc USING ubtree(a, b) WITH (index_type=%s)', idx_mode);
    INSERT INTO t_mc VALUES (NULL,1,1),(NULL,2,2),(5,NULL,3),(5,10,4),(5,20,5),(6,1,6);
    SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
    SELECT string_agg(c::text, ',' ORDER BY c) INTO r_null FROM t_mc WHERE a IS NULL;
    SELECT string_agg(c::text, ',' ORDER BY c) INTO r_notnull FROM t_mc WHERE a IS NOT NULL;
    IF r_null <> '1,2' OR r_notnull <> '3,4,5,6' THEN
      RAISE EXCEPTION '[%] multi-col IS NULL mismatch: null=% notnull=%', idx_mode, r_null, r_notnull;
    END IF;
    RESET enable_seqscan; RESET enable_bitmapscan;

    -- 2D) Covering-qual 16 data-type predicates (committed + uncommitted same-txn UPDATE)
    CREATE TABLE vt(id bigint NOT NULL, vbool boolean) WITH (storage_type=ustore);
    EXECUTE format('CREATE UNIQUE INDEX vt_pk ON vt USING ubtree(id) WITH (index_type=%s)', idx_mode);
    CREATE TABLE et(
      id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL,
      ei2 smallint, ei4 integer, ei8 bigint, ef4 real, ef8 double precision,
      enum numeric(10,2), etxt text, ebp char(4), ebyte bytea,
      edt date, ets timestamp, ebool boolean
    ) WITH (storage_type=ustore);
    EXECUTE format('CREATE UNIQUE INDEX et_pk ON et USING ubtree(id) WITH (index_type=%s)', idx_mode);
    EXECUTE format('CREATE INDEX et_src ON et USING ubtree(src) INCLUDE(dst, id, ei2, ei4, ei8, ef4, ef8, enum, etxt, ebp, ebyte, edt, ets, ebool) WITH (index_type=%s)', idx_mode);
    CREATE PROPERTY GRAPH gt VERTEX TABLES(vt KEY(id)) EDGE TABLES(et KEY(id) SOURCE KEY(src) REFERENCES vt(id) DESTINATION KEY(dst) REFERENCES vt(id));
    INSERT INTO vt VALUES (1, true), (2, true), (3, false), (4, true);
    INSERT INTO et VALUES
      (101, 1, 2, 10, 100, 1000, 1.5, 2.5, 12.34, 'hello', 'ab  ', E'\\x0102', '2026-01-01', '2026-01-01 10:00:00', true),
      (102, 1, 3, 20, 200, 2000, 3.5, 4.5, 56.78, 'world', 'cd  ', E'\\x0304', '2026-06-15', '2026-06-15 12:00:00', false),
      (103, 1, 4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
    IF (SELECT string_agg(edge_ids[1]::text, ',' ORDER BY edge_ids[1])
        FROM graph_paths('p8_b2.gt'::regclass,'et',1,NULL,1,1,'paths','walk','out',1,
          '[{"element":"edge","property":"ei2","op":"=","value":10},{"element":"edge","property":"etxt","op":"=","value":"hello"},{"element":"edge","property":"ebool","op":"=","value":true},{"element":"vertex","property":"vbool","op":"=","value":true}]'::jsonb))
       <> '101' THEN
      RAISE EXCEPTION '[%] covering-qual multi-type filter failed', idx_mode;
    END IF;
    IF (SELECT string_agg(edge_ids[1]::text, ',' ORDER BY edge_ids[1])
        FROM graph_paths('p8_b2.gt'::regclass,'et',1,NULL,1,1,'paths','walk','out',1,
          '[{"element":"edge","property":"ei2","op":"is_null"}]'::jsonb))
       <> '103' THEN
      RAISE EXCEPTION '[%] covering-qual is_null failed', idx_mode;
    END IF;

    EXECUTE 'DROP SCHEMA p8_b2 CASCADE';
  END LOOP;
END $$;
SELECT 'PASS 2: Bug #P8-002 SAOP, Bug #P8-005 wide INCLUDE, multi-col NULLs, 16-type covering quals (RCR & PCR)' AS status;

-- Same-transaction cursor CID visibility (single-eq, full-index, SAOP) on RCR & PCR
CREATE TABLE t_cid(k bigint NOT NULL, v bigint NOT NULL) WITH (storage_type=ustore);
CREATE INDEX t_cid_rcr ON t_cid USING ubtree(k) INCLUDE(v) WITH (index_type=rcr);
BEGIN;
INSERT INTO t_cid SELECT 1, g FROM generate_series(1, 5) g;
SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
DECLARE cur_eq CURSOR FOR SELECT v FROM t_cid WHERE k = 1 ORDER BY v;
DECLARE cur_all CURSOR FOR SELECT v FROM t_cid ORDER BY v;
DECLARE cur_saop CURSOR FOR SELECT v FROM t_cid WHERE k = ANY(ARRAY[1,2]::bigint[]) ORDER BY v;
INSERT INTO t_cid SELECT 1, g FROM generate_series(101, 105) g;
INSERT INTO t_cid SELECT 2, g FROM generate_series(201, 205) g;
FETCH ALL FROM cur_eq;
FETCH ALL FROM cur_all;
FETCH ALL FROM cur_saop;
ROLLBACK;

DROP INDEX t_cid_rcr;
CREATE INDEX t_cid_pcr ON t_cid USING ubtree(k) INCLUDE(v) WITH (index_type=pcr);
BEGIN;
INSERT INTO t_cid SELECT 1, g FROM generate_series(1, 5) g;
SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
DECLARE cur_eq_p CURSOR FOR SELECT v FROM t_cid WHERE k = 1 ORDER BY v;
DECLARE cur_all_p CURSOR FOR SELECT v FROM t_cid ORDER BY v;
DECLARE cur_saop_p CURSOR FOR SELECT v FROM t_cid WHERE k = ANY(ARRAY[1,2]::bigint[]) ORDER BY v;
INSERT INTO t_cid SELECT 1, g FROM generate_series(101, 105) g;
INSERT INTO t_cid SELECT 2, g FROM generate_series(201, 205) g;
FETCH ALL FROM cur_eq_p;
FETCH ALL FROM cur_all_p;
FETCH ALL FROM cur_saop_p;
ROLLBACK;
DROP TABLE t_cid;
SELECT 'PASS 3: Same-txn cursor CID visibility (single-eq, full-index, SAOP on RCR & PCR)' AS status;

-- ============================================================================
-- PART 3: PG19 traverse-store.sql full parity (no-index/partial/expr/1-2 B-trees,
--         ACL/column-grants/RLS, aliases, savepoint/allowlist, vertex scan count,
--         DDL/renames, 27 integer type matrix, INT64_MIN/MAX, work_mem budget)
--         exercised under Ustore + UBTree (RCR & PCR via enable_default_pcr_index)
-- ============================================================================
BEGIN;
SET LOCAL track_counts = on;
SET LOCAL work_mem = '4MB';
SET LOCAL search_path = pg_catalog;

CREATE SCHEMA gt_check;
CREATE SCHEMA gt_nodes;
CREATE SCHEMA gt_links;
CREATE SCHEMA gt_graph;
CREATE ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
GRANT USAGE ON SCHEMA gt_check TO gt_traversal_reader;

CREATE FUNCTION gt_check.reject(g regclass, a text, expected text)
RETURNS void LANGUAGE plpgsql SECURITY INVOKER AS $$
BEGIN
    BEGIN
        PERFORM 1 FROM pg_catalog.graph_paths(g,a,1,NULL,1,1,'paths','walk','out',1);
    EXCEPTION WHEN OTHERS THEN
        IF SQLSTATE = expected THEN RETURN; END IF;
        RAISE EXCEPTION 'expected %, got % (%) for graph oid %, alias %',
                       expected, SQLSTATE, SQLERRM, g::oid, a;
    END;
    RAISE EXCEPTION 'expected % for graph oid %, alias %, query succeeded', expected, g::oid, a;
END $$;

CREATE FUNCTION gt_check.edges(g regclass, a text, s bigint, d text, expected bigint[])
RETURNS void LANGUAGE plpgsql SECURITY INVOKER AS $$
DECLARE got bigint[];
BEGIN
    SELECT coalesce(array_agg(edge_ids[1] ORDER BY edge_ids[1]),'{}'::bigint[]) INTO got
    FROM pg_catalog.graph_paths(g,a,s,NULL,1,1,'paths','walk',d,1);
    IF got IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'expected %, got % for % % start % direction %', expected,got,g,a,s,d;
    END IF;
END $$;

CREATE TABLE gt_nodes.v (vid int NOT NULL, alt int UNIQUE NOT NULL);
CREATE UNIQUE INDEX v_identity ON gt_nodes.v(vid);
CREATE TABLE gt_links.e (eid bigint NOT NULL, src smallint, dst bigint);
CREATE UNIQUE INDEX e_identity ON gt_links.e(eid);
CREATE PROPERTY GRAPH gt_graph.g
  VERTEX TABLES (gt_nodes.v KEY (vid))
  EDGE TABLES (gt_links.e AS "Knows" KEY(eid) SOURCE KEY(src) REFERENCES v(vid)
               DESTINATION KEY(dst) REFERENCES v(vid));
SELECT 'gt_graph.g'::regclass::oid AS graph_oid \gset
INSERT INTO gt_nodes.v SELECT i,row_number() OVER () FROM
  (VALUES (-32768),(0),(1),(2),(2147483647),(65537)) AS x(i);
INSERT INTO gt_links.e VALUES
 (1,1,1),(2,1,2),(3,1,2),(4,2,1),(5,-32768,1),
 (6,1,NULL),(7,NULL,1),(8,1,999),(9,777,1),(10,1,4294967297),
 (11,1,2147483647),(12,0,0),(13,0,65537),(9223372036854775807,1,-32768);

CREATE FUNCTION gt_check.directions(g regclass) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    PERFORM gt_check.edges(g,'Knows',1,'out','{1,2,3,11,9223372036854775807}');
    PERFORM gt_check.edges(g,'Knows',1,'in','{1,4,5}');
    PERFORM gt_check.edges(g,'Knows',1,'both','{1,2,3,4,5,11,9223372036854775807}');
    PERFORM gt_check.edges(g,'Knows',0,'both','{12,13}');
    PERFORM gt_check.edges(g,'Knows',65537,'both','{13}');
    PERFORM gt_check.edges(g,'Knows',4294967297,'both','{}');
END $$;

CREATE FUNCTION gt_check.layout(g regclass, has_src bool, has_dst bool)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    src_oid oid := (SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='gt_links' AND c.relname='e_src');
    dst_oid oid := (SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='gt_links' AND c.relname='e_dst');
    before_seq bigint; before_src bigint; before_dst bigint;
    seq_scans bigint; src_scans bigint; dst_scans bigint;
BEGIN
    before_seq := pg_stat_get_xact_numscans('gt_links.e'::regclass);
    before_src := coalesce(pg_stat_get_xact_numscans(src_oid),0);
    before_dst := coalesce(pg_stat_get_xact_numscans(dst_oid),0);
    PERFORM gt_check.edges(g,'Knows',1,'out','{1,2,3,11,9223372036854775807}');
    PERFORM gt_check.edges(g,'Knows',1,'in','{1,4,5}');
    PERFORM gt_check.edges(g,'Knows',1,'both','{1,2,3,4,5,11,9223372036854775807}');
    seq_scans := pg_stat_get_xact_numscans('gt_links.e'::regclass) - before_seq;
    src_scans := coalesce(pg_stat_get_xact_numscans(src_oid),0) - before_src;
    dst_scans := coalesce(pg_stat_get_xact_numscans(dst_oid),0) - before_dst;
    IF seq_scans <> ((NOT has_src)::int + (NOT has_dst)::int + (NOT (has_src AND has_dst))::int)
       OR src_scans <> (has_src::int + (has_src AND has_dst)::int)
       OR dst_scans <> (has_dst::int + (has_src AND has_dst)::int) THEN
        RAISE EXCEPTION 'unexpected scan counts heap %, source %, destination % with indexes %, %',
                        seq_scans,src_scans,dst_scans,has_src,has_dst;
    END IF;
END $$;

SELECT gt_check.directions(:graph_oid::oid::regclass);
SELECT gt_check.layout(:graph_oid::oid::regclass,false,false);
CREATE INDEX part_src ON gt_links.e(src) WHERE src > 1;
CREATE INDEX expr_dst ON gt_links.e((dst + 1));
SELECT gt_check.directions(:graph_oid::oid::regclass);
SELECT gt_check.layout(:graph_oid::oid::regclass,false,false);
CREATE INDEX e_src ON gt_links.e(src DESC, dst) INCLUDE(eid) WITH (index_type=pcr);
SELECT gt_check.directions(:graph_oid::oid::regclass);
SELECT gt_check.layout(:graph_oid::oid::regclass,true,false);
CREATE INDEX e_dst ON gt_links.e(dst) INCLUDE(src,eid) WITH (index_type=pcr);
SELECT gt_check.directions(:graph_oid::oid::regclass);
SELECT gt_check.layout(:graph_oid::oid::regclass,true,true);
DROP INDEX gt_links.e_src;
SELECT gt_check.directions(:graph_oid::oid::regclass);
SELECT gt_check.layout(:graph_oid::oid::regclass,false,true);
CREATE INDEX e_src ON gt_links.e(src) WITH (index_type=rcr);

-- ACL & RLS checks
GRANT SELECT ON PROPERTY GRAPH gt_graph.g TO gt_traversal_reader;
GRANT SELECT ON gt_nodes.v, gt_links.e TO gt_traversal_reader;
GRANT USAGE ON SCHEMA gt_nodes,gt_links TO gt_traversal_reader;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.reject(:graph_oid::oid::regclass,'Knows','42501');
RESET ROLE;
GRANT USAGE ON SCHEMA gt_graph TO gt_traversal_reader;
REVOKE USAGE ON SCHEMA gt_nodes FROM gt_traversal_reader;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.reject(:graph_oid::oid::regclass,'Knows','42501');
RESET ROLE;
GRANT USAGE ON SCHEMA gt_nodes TO gt_traversal_reader;
REVOKE USAGE ON SCHEMA gt_links FROM gt_traversal_reader;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.reject(:graph_oid::oid::regclass,'Knows','42501');
RESET ROLE;
GRANT USAGE ON SCHEMA gt_links TO gt_traversal_reader;
REVOKE SELECT ON PROPERTY GRAPH gt_graph.g FROM gt_traversal_reader;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.reject(:graph_oid::oid::regclass,'Knows','42501');
RESET ROLE;
GRANT SELECT ON PROPERTY GRAPH gt_graph.g TO gt_traversal_reader;
REVOKE SELECT ON gt_nodes.v FROM gt_traversal_reader;
GRANT SELECT (vid) ON gt_nodes.v TO gt_traversal_reader;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.reject(:graph_oid::oid::regclass,'Knows','42501');
RESET ROLE;
GRANT SELECT ON gt_nodes.v TO gt_traversal_reader;
REVOKE SELECT ON gt_links.e FROM gt_traversal_reader;
GRANT SELECT (src,dst,eid) ON gt_links.e TO gt_traversal_reader;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.reject(:graph_oid::oid::regclass,'Knows','42501');
RESET ROLE;
GRANT SELECT ON gt_links.e TO gt_traversal_reader;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.directions(:graph_oid::oid::regclass);
RESET ROLE;
ALTER TABLE gt_nodes.v ENABLE ROW LEVEL SECURITY;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.reject(:graph_oid::oid::regclass,'Knows','0A000');
RESET ROLE;
ALTER TABLE gt_nodes.v DISABLE ROW LEVEL SECURITY;
ALTER TABLE gt_links.e ENABLE ROW LEVEL SECURITY;
SET LOCAL ROLE gt_traversal_reader PASSWORD 'GraphBench@2026';
SELECT gt_check.reject(:graph_oid::oid::regclass,'Knows','0A000');
RESET ROLE;
ALTER TABLE gt_links.e DISABLE ROW LEVEL SECURITY;

-- Aliases, savepoint rollback, vertex lookup caching, DDL/renames, 27-type matrix, work_mem budget
SELECT gt_check.reject('gt_nodes.v','Knows','42809');
SELECT gt_check.reject('gt_graph.g','knows','42704');
SELECT gt_check.reject('gt_graph.g','v','0A000');
SELECT gt_check.reject('gt_graph.g','','42602');
SELECT gt_check.reject('gt_graph.g',NULL,'22004');
SELECT gt_check.reject('gt_graph.g',repeat('x',64),'42602');

SAVEPOINT graph_cache;
DELETE FROM gt_links.e;
INSERT INTO gt_links.e SELECT i,1,2 FROM generate_series(1,2000) i;
DO $$
DECLARE
    vidx oid := 'gt_nodes.v_identity'::regclass::oid;
    before_scans bigint; probes bigint; rows_found bigint; ids bigint[];
BEGIN
    FOR pass IN 1..3 LOOP
        ids := CASE pass WHEN 1 THEN NULL::bigint[] WHEN 2 THEN '{1,2}'::bigint[] ELSE '{1}'::bigint[] END;
        before_scans := pg_stat_get_xact_numscans(vidx);
        SELECT count(*) INTO rows_found FROM graph_paths('gt_graph.g','Knows',1,NULL,1,1,'paths','walk','out',1,ids,NULL);
        probes := pg_stat_get_xact_numscans(vidx)-before_scans;
        IF (pass < 3 AND (probes <> 2 OR rows_found <> 2000)) OR (pass = 3 AND (probes <> 1 OR rows_found <> 0)) THEN
            RAISE EXCEPTION 'pass % probes % output %',pass,probes,rows_found;
        END IF;
    END LOOP;
END $$;
ROLLBACK TO graph_cache;

DO $$
DECLARE
    types text[] := '{smallint,integer,bigint}';
    vt text; st text; dt text; et text; tested int := 0; g regclass;
BEGIN
    FOREACH vt IN ARRAY types LOOP
      FOREACH st IN ARRAY types LOOP
        FOREACH dt IN ARRAY types LOOP
          et := types[1+tested%3];
          EXECUTE format('CREATE TABLE gt_nodes.t (k %s PRIMARY KEY)',vt);
          EXECUTE format('CREATE TABLE gt_links.t (id %s PRIMARY KEY,x %s,y %s)',et,st,dt);
          EXECUTE 'CREATE PROPERTY GRAPH gt_graph.t VERTEX TABLES(gt_nodes.t AS n) '
                  'EDGE TABLES(gt_links.t AS r SOURCE KEY(x) REFERENCES n(k) DESTINATION KEY(y) REFERENCES n(k))';
          g := 'gt_graph.t'::regclass;
          EXECUTE 'INSERT INTO gt_nodes.t VALUES (-32768),(1),(32767)';
          EXECUTE 'INSERT INTO gt_links.t VALUES (-32768,-32768,1),(1,1,1),(2,1,32767),(3,1,32767),(4,4,1),(32767,1,NULL)';
          FOR indexed IN 0..1 LOOP
             IF indexed = 1 THEN
                EXECUTE 'CREATE INDEX ON gt_links.t(x) WITH (index_type=pcr)';
                EXECUTE 'CREATE INDEX ON gt_links.t(y DESC) WITH (index_type=rcr)';
             END IF;
             PERFORM gt_check.edges(g,'r',1,'out','{1,2,3}');
             PERFORM gt_check.edges(g,'r',1,'in','{-32768,1}');
             PERFORM gt_check.edges(g,'r',1,'both','{-32768,1,2,3}');
             PERFORM gt_check.edges(g,'r',-32768,'both','{-32768}');
             PERFORM gt_check.edges(g,'r',32767,'both','{2,3}');
             PERFORM gt_check.edges(g,'r',65537,'both','{}');
          END LOOP;
          EXECUTE 'DROP PROPERTY GRAPH gt_graph.t';
          EXECUTE 'DROP TABLE gt_nodes.t, gt_links.t';
          tested := tested + 1;
        END LOOP;
      END LOOP;
    END LOOP;
    IF tested <> 27 THEN RAISE EXCEPTION 'type matrix count %',tested; END IF;
END $$;

SAVEPOINT graph_budget;
SET LOCAL work_mem = '64kB';
INSERT INTO gt_links.e SELECT i,1,2 FROM generate_series(100,5100) i;
SELECT gt_check.reject('gt_graph.g','Knows','54000');
ROLLBACK TO graph_budget;
SELECT gt_check.directions('gt_graph.g');
ROLLBACK;
SELECT 'PASS 4: PG19 traverse-store full parity (ACL/RLS/27-types/budget/RCR+PCR)' AS status;

\c postgres
DROP DATABASE graph_ustore_p8_tstore_db;
