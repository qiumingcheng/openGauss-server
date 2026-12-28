--
-- graph_ustore_p8_diff_ddl: Permanent P8 regression covering:
--   1) Multi-label / multi-table RCR+PCR mixed property graph + VIEW + CTE + LATERAL + UNION ALL
--   2) Vertex unique index with INCLUDE & companion multi-column unique index
--   3) PREPARE/EXECUTE across ALTER TABLE ADD/DROP COLUMN, VACUUM FULL, REINDEX,
--      and DROP PROPERTY GRAPH CASCADE cleaning up views & pg_graph_statistic
--   4) Heterogeneous multi-label graph_sequence_paths
--   5) Empty graph, single-vertex depth-0, negative/NaN/Infinity weight error rejections
--   6) Deterministic small-graph differential check (DESC + NULLS FIRST + self-loops +
--      parallel edges + dangling edges + NULLs) on RCR & PCR
--
CREATE DATABASE graph_ustore_p8_ddl_db DBCOMPATIBILITY 'PG';
\c graph_ustore_p8_ddl_db

SET statement_timeout = '30s';
SET lockwait_timeout = '10s';
SET enable_default_ustore_table = on;
SET enable_graph_btree = on;
SET enable_graph_idp = on;
SET enable_codegen = off;
SET client_min_messages = warning;

CREATE SCHEMA p8_ddl;
SET search_path = p8_ddl, pg_catalog;

-- 1) Multi-label / multi-table RCR+PCR mixed graph + VIEW + CTE + LATERAL + UNION ALL
CREATE TABLE person(id bigint NOT NULL, name text, score int) WITH (storage_type=ustore);
CREATE UNIQUE INDEX person_pk ON person USING ubtree(id) WITH (index_type=rcr);
CREATE TABLE company(id bigint NOT NULL, title text) WITH (storage_type=ustore);
CREATE UNIQUE INDEX company_pk ON company USING ubtree(id) WITH (index_type=pcr);
CREATE TABLE knows(id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL, weight double precision) WITH (storage_type=ustore);
CREATE UNIQUE INDEX knows_pk ON knows USING ubtree(id) WITH (index_type=rcr);
CREATE INDEX knows_src ON knows USING ubtree(src) INCLUDE(dst, id, weight) WITH (index_type=rcr);
CREATE INDEX knows_dst ON knows USING ubtree(dst) INCLUDE(src, id, weight) WITH (index_type=rcr);
CREATE TABLE works_at(id bigint NOT NULL, pid bigint NOT NULL, cid bigint NOT NULL) WITH (storage_type=ustore);
CREATE UNIQUE INDEX works_pk ON works_at USING ubtree(id) WITH (index_type=pcr);
CREATE INDEX works_pid ON works_at USING ubtree(pid) INCLUDE(cid, id) WITH (index_type=pcr);
CREATE INDEX works_cid ON works_at USING ubtree(cid) INCLUDE(pid, id) WITH (index_type=pcr);

INSERT INTO person VALUES (1,'Alice',10),(2,'Bob',20),(3,'Carol',30),(4,'Dave',40);
INSERT INTO company VALUES (100,'Acme'),(200,'Beta');
INSERT INTO knows VALUES (1,1,2,1.0),(2,2,3,2.0),(3,3,4,1.5),(4,1,3,5.0);
INSERT INTO works_at VALUES (10,1,100),(11,2,100),(12,3,200),(13,4,200);

CREATE PROPERTY GRAPH sn
  VERTEX TABLES (
    person KEY(id) LABEL Person PROPERTIES(id, name, score),
    company KEY(id) LABEL Company PROPERTIES(id, title)
  )
  EDGE TABLES (
    knows KEY(id) SOURCE KEY(src) REFERENCES person(id) DESTINATION KEY(dst) REFERENCES person(id) LABEL Knows PROPERTIES(id, weight),
    works_at KEY(id) SOURCE KEY(pid) REFERENCES person(id) DESTINATION KEY(cid) REFERENCES company(id) LABEL WorksAt PROPERTIES(id)
  );
ANALYZE person; ANALYZE company; ANALYZE knows; ANALYZE works_at;

CREATE VIEW v_friends_co AS
SELECT * FROM GRAPH_TABLE(sn MATCH (p1 IS Person)-[k IS Knows]->(p2 IS Person)-[w IS WorksAt]->(c IS Company)
                          COLUMNS(p1.id AS p1, p2.id AS p2, c.title AS co)) gt;

DO $$
DECLARE bt_res text; rel_res text;
BEGIN
  SET LOCAL enable_graph_btree = on; SET LOCAL enable_graph_idp = on;
  SELECT string_agg(p1 || ',' || p2 || ',' || co, ';' ORDER BY p1, p2, co) INTO bt_res FROM v_friends_co WHERE p1 = 1;
  SET LOCAL enable_graph_btree = off;
  SELECT string_agg(p1 || ',' || p2 || ',' || co, ';' ORDER BY p1, p2, co) INTO rel_res FROM v_friends_co WHERE p1 = 1;
  IF bt_res IS DISTINCT FROM rel_res OR bt_res <> '1,2,Acme;1,3,Beta' THEN
    RAISE EXCEPTION 'VIEW mismatch bt=% rel=%', bt_res, rel_res;
  END IF;

  SET LOCAL enable_graph_btree = on;
  WITH seeds AS (SELECT id FROM person WHERE id IN (1, 2))
  SELECT string_agg(s.id || '->' || gt.p2, ';' ORDER BY s.id, gt.p2) INTO bt_res
  FROM seeds s,
       LATERAL (SELECT * FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id = s.id)-[e IS Knows]->(b IS Person) COLUMNS(b.id AS p2)) g) gt;
  SET LOCAL enable_graph_btree = off;
  WITH seeds AS (SELECT id FROM person WHERE id IN (1, 2))
  SELECT string_agg(s.id || '->' || gt.p2, ';' ORDER BY s.id, gt.p2) INTO rel_res
  FROM seeds s,
       LATERAL (SELECT * FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id = s.id)-[e IS Knows]->(b IS Person) COLUMNS(b.id AS p2)) g) gt;
  IF bt_res IS DISTINCT FROM rel_res OR bt_res <> '1->2;1->3;2->3' THEN
    RAISE EXCEPTION 'LATERAL mismatch bt=% rel=%', bt_res, rel_res;
  END IF;

  SET LOCAL enable_graph_btree = on;
  SELECT string_agg(src || ':' || dst, ';' ORDER BY src, dst) INTO bt_res FROM (
    SELECT * FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id=1)-[e IS Knows]->(b IS Person) COLUMNS(a.id AS src, b.id AS dst)) g1
    UNION ALL
    SELECT * FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id=3)-[e IS Knows]->(b IS Person) COLUMNS(a.id AS src, b.id AS dst)) g2
  ) u;
  SET LOCAL enable_graph_btree = off;
  SELECT string_agg(src || ':' || dst, ';' ORDER BY src, dst) INTO rel_res FROM (
    SELECT * FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id=1)-[e IS Knows]->(b IS Person) COLUMNS(a.id AS src, b.id AS dst)) g1
    UNION ALL
    SELECT * FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id=3)-[e IS Knows]->(b IS Person) COLUMNS(a.id AS src, b.id AS dst)) g2
  ) u;
  IF bt_res IS DISTINCT FROM rel_res OR bt_res <> '1:2;1:3;3:4' THEN
    RAISE EXCEPTION 'UNION ALL mismatch bt=% rel=%', bt_res, rel_res;
  END IF;
END $$;
SELECT 'PASS 1: mixed RCR+PCR multi-label graph, VIEW, CTE+LATERAL, UNION ALL' AS status;

-- 2) Vertex unique index with INCLUDE & companion multi-column unique index
CREATE TABLE mv(id bigint NOT NULL, extra int NOT NULL) WITH (storage_type=ustore);
CREATE UNIQUE INDEX mv_pk ON mv USING ubtree(id) INCLUDE(extra) WITH (index_type=pcr);
CREATE UNIQUE INDEX mv_multi ON mv USING ubtree(id, extra) WITH (index_type=rcr);
CREATE TABLE me(id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL) WITH (storage_type=ustore);
CREATE UNIQUE INDEX me_pk ON me USING ubtree(id) WITH (index_type=pcr);
CREATE INDEX me_src ON me USING ubtree(src) INCLUDE(dst, id) WITH (index_type=pcr);
INSERT INTO mv SELECT g, g * 10 FROM generate_series(1, 20) g;
INSERT INTO me SELECT g, 1, g FROM generate_series(2, 15) g;
CREATE PROPERTY GRAPH mg VERTEX TABLES(mv KEY(id)) EDGE TABLES(me KEY(id) SOURCE KEY(src) REFERENCES mv(id) DESTINATION KEY(dst) REFERENCES mv(id));
SELECT count(*) AS mv_inc_paths FROM graph_paths('p8_ddl.mg'::regclass, 'me', 1, NULL, 1, 1, 'paths', 'walk', 'out', 1);

-- 3) PREPARE/EXECUTE + ALTER TABLE + VACUUM FULL + REINDEX + DROP GRAPH CASCADE + pg_graph_statistic cleanup
DO $$
DECLARE
  v_scope jsonb;
  v_sid oid;
  v_opts jsonb := '{"mode":"full","seed":1,"vertex_sample_target":64,"strata":4,"heavy_hitter_limit":8,"max_scan_pages":10000,"max_examined_entries":100000,"max_bindings":10000,"max_entries_per_seed":1000,"max_memory_bytes":1048576,"max_payload_bytes":65536,"max_profiles":64,"deadline_ms":10000,"lock_timeout_ms":5000,"throttle_delay_ms":0}'::jsonb;
BEGIN
  v_scope := pg_graph_statistic_scope(
    format('{"catalog_provider_oid":0,"graph_oid":%s,"edge_element_oid":%s,"index_relid":0,"effective_role":%s,"endpoint_domain":%s,"scope_kind":1,"direction":1,"path_mode":1,"result_mode":1,"catalog_generation":1,"security_generation":1,"build_generation":0,"semantic_fingerprint":0}',
      'p8_ddl.sn'::regclass::oid,
      (SELECT oid FROM pg_propgraph_element WHERE pgepgid = 'p8_ddl.sn'::regclass::oid AND pgekind = 'e' LIMIT 1),
      (SELECT oid FROM pg_authid WHERE rolname = current_user),
      'p8_ddl.knows'::regclass::oid)::jsonb);
  v_sid := pg_graph_statistic_create(v_scope, '{}'::jsonb);
  IF pg_graph_statistic_collect(v_sid, v_opts) IS NULL THEN
    RAISE EXCEPTION 'collect returned NULL';
  END IF;
END $$;

PREPARE p_sn(bigint) AS
/*+ GraphRoute(btree) */
SELECT p2 FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id=$1)-[e1 IS Knows]->(b IS Person)-[e2 IS Knows]->(c IS Person) COLUMNS(c.id AS p2)) gt ORDER BY p2;
EXECUTE p_sn(1); EXECUTE p_sn(1); EXECUTE p_sn(1); EXECUTE p_sn(1); EXECUTE p_sn(1); EXECUTE p_sn(1);
ALTER TABLE knows ADD COLUMN note text DEFAULT 'hi';
VACUUM FULL knows;
REINDEX TABLE knows;
VACUUM FULL person;
SELECT count(*) AS after_alter_vf_cnt FROM (
  /*+ GraphRoute(btree) */
  SELECT * FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id=1)-[e1 IS Knows]->(b IS Person)-[e2 IS Knows]->(c IS Person) COLUMNS(c.id AS p2)) gt
) t;
ALTER TABLE knows DROP COLUMN note;
SELECT count(*) AS after_dropcol_cnt FROM (
  /*+ GraphRoute(btree) */
  SELECT * FROM GRAPH_TABLE(sn MATCH (a IS Person WHERE a.id=1)-[e1 IS Knows]->(b IS Person)-[e2 IS Knows]->(c IS Person) COLUMNS(c.id AS p2)) gt
) t;
DEALLOCATE p_sn;

CREATE TEMP TABLE p8_sn_oid(oid oid);
INSERT INTO p8_sn_oid SELECT 'p8_ddl.sn'::regclass::oid;
DROP PROPERTY GRAPH sn CASCADE;
DO $$
DECLARE leftover_stat int; leftover_view int; v_oid oid;
BEGIN
  SELECT oid INTO v_oid FROM p8_sn_oid;
  SELECT count(*) INTO leftover_stat FROM pg_graph_statistic WHERE gstgraphid = v_oid;
  SELECT count(*) INTO leftover_view FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname='p8_ddl' AND c.relname='v_friends_co';
  IF leftover_stat <> 0 OR leftover_view <> 0 THEN
    RAISE EXCEPTION 'DROP GRAPH CASCADE leftover stat=% view=%', leftover_stat, leftover_view;
  END IF;
END $$;
DROP TABLE p8_sn_oid;
SELECT 'PASS 2: ALTER TABLE / VACUUM FULL / REINDEX / DROP GRAPH CASCADE + pg_graph_statistic cleanup' AS status;

-- 4) Heterogeneous multi-label graph_sequence_paths
CREATE PROPERTY GRAPH sn2
  VERTEX TABLES (person KEY(id) LABEL Person, company KEY(id) LABEL Company)
  EDGE TABLES (
    knows KEY(id) SOURCE KEY(src) REFERENCES person(id) DESTINATION KEY(dst) REFERENCES person(id) LABEL Knows,
    works_at KEY(id) SOURCE KEY(pid) REFERENCES person(id) DESTINATION KEY(cid) REFERENCES company(id) LABEL WorksAt
  );
SELECT count(*) AS seq_all FROM graph_sequence_paths(
  'p8_ddl.sn2'::regclass, ARRAY['knows','works_at'], ARRAY['out','out'],
  'person', 1, NULL, NULL, 1, 1, 'paths', 'walk', 1, NULL);
SELECT count(*) AS seq_one FROM graph_sequence_paths(
  'p8_ddl.sn2'::regclass, ARRAY['knows','works_at'], ARRAY['out','out'],
  'person', 1, 'company', 100, 1, 1, 'paths', 'walk', 1, NULL);

-- 5) Empty graph, single-vertex depth-0, negative / NaN / Infinity weight error rejections
CREATE TABLE ev(id bigint NOT NULL) WITH (storage_type=ustore);
CREATE UNIQUE INDEX ev_pk ON ev USING ubtree(id) WITH (index_type=pcr);
CREATE TABLE ee(id bigint NOT NULL, src bigint, dst bigint, w double precision) WITH (storage_type=ustore);
CREATE UNIQUE INDEX ee_pk ON ee USING ubtree(id) WITH (index_type=pcr);
CREATE INDEX ee_src ON ee USING ubtree(src DESC NULLS FIRST) INCLUDE(dst, id, w) WITH (index_type=pcr);
CREATE INDEX ee_dst ON ee USING ubtree(dst DESC NULLS FIRST) INCLUDE(src, id, w) WITH (index_type=pcr);
CREATE PROPERTY GRAPH eg VERTEX TABLES(ev KEY(id)) EDGE TABLES(ee KEY(id) SOURCE KEY(src) REFERENCES ev(id) DESTINATION KEY(dst) REFERENCES ev(id));

SELECT count(*) AS empty_gt FROM GRAPH_TABLE(eg MATCH (a IS ev WHERE a.id=1)-[e IS ee]->(b IS ev) COLUMNS(b.id AS bid)) gt;
SELECT count(*) AS empty_gp FROM graph_paths('p8_ddl.eg'::regclass, 'ee', 1, NULL, 0, 3, 'paths', 'walk', 'both', 1);
SELECT count(*) AS empty_gw FROM graph_weighted_path('p8_ddl.eg'::regclass, 'ee', 1, 2, 'w', 'out', NULL);

INSERT INTO ev VALUES (1);
SELECT start_vertex, end_vertex, hops FROM graph_paths('p8_ddl.eg'::regclass, 'ee', 1, NULL, 0, 2, 'paths', 'walk', 'out', 1);
SELECT start_vertex, end_vertex, hops, total_weight FROM graph_weighted_path('p8_ddl.eg'::regclass, 'ee', 1, 1, 'w', 'out', NULL);

INSERT INTO ev VALUES (2), (3);
INSERT INTO ee VALUES (1, 1, 2, -1.0);
DO $$
DECLARE bad_w double precision; rejected bool;
BEGIN
  FOREACH bad_w IN ARRAY ARRAY[-1.0::double precision, 'NaN'::double precision, 'Infinity'::double precision] LOOP
    UPDATE p8_ddl.ee SET w = bad_w WHERE id = 1;
    rejected := false;
    BEGIN
      PERFORM 1 FROM graph_weighted_path('p8_ddl.eg'::regclass, 'ee', 1, 2, 'w', 'out', NULL);
    EXCEPTION WHEN OTHERS THEN
      rejected := true;
    END;
    IF NOT rejected THEN
      RAISE EXCEPTION 'bad weight % was NOT rejected by graph_weighted_path', bad_w;
    END IF;
  END LOOP;
END $$;

-- 6) Deterministic small-graph differential check (DESC + NULLS FIRST + self-loop + parallel + dangling + NULLs)
TRUNCATE ee;
INSERT INTO ev VALUES (-10), (0), (4), (5);
INSERT INTO ee VALUES
  (1, -10, -10, 0.0), (2, -10, 0, 1.0), (3, -10, 0, 1.0),
  (4, 0, 1, 2.5), (5, 1, 2, 1.0), (6, 2, 3, 1.0), (7, 0, 3, 10.0),
  (8, 1, 99, 1.0), (9, 99, 2, 1.0), (10, NULL, 1, 1.0), (11, 1, NULL, 1.0);
ANALYZE ev; ANALYZE ee;
DO $$
DECLARE bt_res text; rel_res text;
BEGIN
  SET LOCAL enable_graph_btree = on; SET LOCAL enable_graph_idp = on;
  SELECT string_agg(a||','||b||','||c, ';' ORDER BY a,b,c) INTO bt_res FROM (
    SELECT * FROM GRAPH_TABLE(eg MATCH (v0 IS ev WHERE v0.id=-10)-[e1 IS ee]->(v1 IS ev)-[e2 IS ee]->(v2 IS ev)-[e3 IS ee]->(v3 IS ev)
      COLUMNS(v1.id AS a, v2.id AS b, v3.id AS c)) gt
  ) s;
  SET LOCAL enable_graph_btree = off;
  SELECT string_agg(a||','||b||','||c, ';' ORDER BY a,b,c) INTO rel_res FROM (
    SELECT * FROM GRAPH_TABLE(eg MATCH (v0 IS ev WHERE v0.id=-10)-[e1 IS ee]->(v1 IS ev)-[e2 IS ee]->(v2 IS ev)-[e3 IS ee]->(v3 IS ev)
      COLUMNS(v1.id AS a, v2.id AS b, v3.id AS c)) gt
  ) s;
  IF bt_res IS DISTINCT FROM rel_res THEN
    RAISE EXCEPTION 'DESC NULLS FIRST 3-hop diff mismatch bt=% rel=%', bt_res, rel_res;
  END IF;
END $$;
SELECT start_vertex, end_vertex, hops, total_weight FROM graph_weighted_path('p8_ddl.eg'::regclass, 'ee', -10, 3, 'w', 'out', NULL);
SELECT 'PASS 3: empty/single/bad-weights/DESC+NULLS_FIRST differential parity' AS status;

\c postgres
DROP DATABASE graph_ustore_p8_ddl_db;
