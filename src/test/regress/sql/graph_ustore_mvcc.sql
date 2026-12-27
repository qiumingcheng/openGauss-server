--
-- graph_ustore_mvcc: Core Ustore MVCC, in-place UPDATE / DELETE / SAVEPOINT / ROLLBACK,
-- REPEATABLE READ & cursor snapshots across concurrent autonomous commits,
-- pg_graph_statistic_collect & REINDEX plan-cache invalidation, and RCR vs PCR parity.
-- Derived from test_ustore_concurrency.py as a deterministic native fastcheck test.
--
CREATE DATABASE graph_ustore_mvcc_db DBCOMPATIBILITY 'PG';
\c graph_ustore_mvcc_db

SET enable_default_ustore_table = on;
SET enable_graph_btree = on;
SET enable_graph_idp = on;
SET enable_codegen = off;
SET client_min_messages = warning;

CREATE SCHEMA ug_mvcc;
SET search_path = ug_mvcc, pg_catalog;

CREATE TABLE v(id bigint PRIMARY KEY, tag text NOT NULL, score int NOT NULL);
CREATE TABLE e(id bigint PRIMARY KEY, src bigint NOT NULL, dst bigint NOT NULL, w int NOT NULL);

CREATE TABLE mvcc_snapshots (
  idx_mode text NOT NULL,
  phase text NOT NULL,
  ep_json jsonb NOT NULL,
  prop_json jsonb NOT NULL,
  sp_json jsonb NOT NULL,
  PRIMARY KEY (idx_mode, phase)
);

CREATE FUNCTION auto_exec(q text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
  EXECUTE q;
END $$;

CREATE FUNCTION record_snap(
  p_mode text, p_phase text, p_ep jsonb, p_prop jsonb, p_sp jsonb
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
  INSERT INTO ug_mvcc.mvcc_snapshots(idx_mode, phase, ep_json, prop_json, sp_json)
  VALUES (p_mode, p_phase, p_ep, p_prop, p_sp);
END $$;

CREATE FUNCTION exec_json_rows(q text) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
  r record;
  arr jsonb := '[]'::jsonb;
BEGIN
  FOR r IN EXECUTE q LOOP
    arr := arr || json_build_array(row_to_json(r))::jsonb;
  END LOOP;
  RETURN arr;
END $$;

CREATE FUNCTION q3_ep_sql() RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT 'SELECT DISTINCT endpoint FROM GRAPH_TABLE(g MATCH '
         || '(a IS v WHERE a.id=1::bigint)-[e1 IS e]->(b IS v)-[e2 IS e]->(c IS v)-[e3 IS e]->(d IS v) '
         || 'COLUMNS (d.id AS endpoint)) gt ORDER BY 1'
$$;

CREATE FUNCTION q3_prop_sql() RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT 'SELECT gt.id, gt.tag, gt.score FROM GRAPH_TABLE(g MATCH '
         || '(a IS v WHERE a.id=1::bigint)-[e1 IS e]->(b IS v)-[e2 IS e]->(c IS v)-[e3 IS e]->(d IS v) '
         || 'COLUMNS (d.id AS id, d.tag AS tag, d.score AS score)) gt ORDER BY 1, 2, 3'
$$;

CREATE FUNCTION q_sp_sql() RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT $q$SELECT hops, vertex_ids FROM graph_paths('g','e',1::bigint,25::bigint,1,10,'shortest','walk','out',1)$q$
$$;

CREATE FUNCTION assert_btree_parity(p_mode text, p_phase text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  ep_on jsonb; ep_off jsonb;
  pr_on jsonb; pr_off jsonb;
  sp_on jsonb; sp_off jsonb;
BEGIN
  PERFORM set_config('enable_graph_btree', 'on', true);
  ep_on := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  pr_on := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  sp_on := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());

  PERFORM set_config('enable_graph_btree', 'off', true);
  ep_off := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  pr_off := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  sp_off := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());

  PERFORM set_config('enable_graph_btree', 'on', true);

  IF ep_on IS DISTINCT FROM ep_off THEN
    RAISE EXCEPTION '[%/%] q3_ep btree on/off mismatch', p_mode, p_phase;
  END IF;
  IF pr_on IS DISTINCT FROM pr_off THEN
    RAISE EXCEPTION '[%/%] q3_prop btree on/off mismatch', p_mode, p_phase;
  END IF;
  IF sp_on IS DISTINCT FROM sp_off THEN
    RAISE EXCEPTION '[%/%] q_sp btree on/off mismatch', p_mode, p_phase;
  END IF;
END $$;

CREATE FUNCTION reset_data() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  TRUNCATE ug_mvcc.v, ug_mvcc.e;
  INSERT INTO ug_mvcc.v SELECT i, 'v' || i, i * 10 FROM generate_series(1, 200) i;
  INSERT INTO ug_mvcc.e
    SELECT (i - 1) * 3 + 1, i, CASE WHEN i < 200 THEN i + 1 ELSE 1 END, 1 FROM generate_series(1, 200) i
    UNION ALL
    SELECT (i - 1) * 3 + 2, i, CASE WHEN i < 199 THEN i + 2 ELSE (i + 2 - 200) END, 2 FROM generate_series(1, 200) i
    UNION ALL
    SELECT (i - 1) * 3 + 3, i, ((i + 6) % 200) + 1, 3 FROM generate_series(1, 200) i;
END $$;

-- Initial setup (UBTree RCR)
SELECT reset_data();
CREATE INDEX e_src ON e USING ubtree (src) INCLUDE (dst, id) WITH (index_type = rcr);
CREATE INDEX e_dst ON e USING ubtree (dst) INCLUDE (src, id) WITH (index_type = rcr);

CREATE PROPERTY GRAPH g
  VERTEX TABLES (v KEY(id))
  EDGE TABLES (e KEY(id) SOURCE KEY(src) REFERENCES v(id) DESTINATION KEY(dst) REFERENCES v(id));

ANALYZE v;
ANALYZE e;

-- Confirm Ustore + UBTree RCR
SELECT c.relname, am.amname, c.reloptions
FROM pg_class c
JOIN pg_namespace ns ON ns.oid = c.relnamespace
LEFT JOIN pg_am am ON am.oid = c.relam
WHERE ns.nspname = 'ug_mvcc'
  AND c.relname IN ('v', 'e', 'e_src', 'e_dst')
ORDER BY c.relname;

-- ============================================================================
-- PASS 1: UBTree RCR
-- ============================================================================
-- 1A. Baseline & btree on/off parity
SELECT assert_btree_parity('rcr', 'baseline');
SELECT record_snap('rcr', 'baseline',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

-- 1B. Ustore in-place UPDATE (fixed-width & expanded-width) + DELETE + INSERT + nested SAVEPOINT + ROLLBACK
BEGIN;
UPDATE v SET score = score + 100 WHERE id <= 40;
SELECT assert_btree_parity('rcr', 'inplace_upd');
SELECT record_snap('rcr', 'inplace_upd',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

SAVEPOINT sp1;
UPDATE v SET tag = repeat('LONG_TAG_', 8) || id WHERE id <= 40;
DELETE FROM e WHERE src = 1 AND dst = 2;
INSERT INTO e VALUES (99999, 1, 25, 1);
SELECT assert_btree_parity('rcr', 'sp1_expanded');
SELECT record_snap('rcr', 'sp1_expanded',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

SAVEPOINT sp2;
DELETE FROM v WHERE id IN (2, 3, 4);
SELECT assert_btree_parity('rcr', 'sp2_deleted_v');
SELECT record_snap('rcr', 'sp2_deleted_v',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

ROLLBACK TO SAVEPOINT sp2;
DO $$
DECLARE
  cur_ep jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  cur_pr jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  cur_sp jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());
  exp_rec record;
BEGIN
  SELECT ep_json, prop_json, sp_json INTO exp_rec
  FROM ug_mvcc.mvcc_snapshots WHERE idx_mode = 'rcr' AND phase = 'sp1_expanded';
  IF cur_ep IS DISTINCT FROM exp_rec.ep_json
     OR cur_pr IS DISTINCT FROM exp_rec.prop_json
     OR cur_sp IS DISTINCT FROM exp_rec.sp_json THEN
    RAISE EXCEPTION '[rcr] ROLLBACK TO sp2 did not restore sp1 state';
  END IF;
END $$;

ROLLBACK TO SAVEPOINT sp1;
DO $$
DECLARE
  cur_ep jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  cur_pr jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  cur_sp jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());
  exp_rec record;
BEGIN
  SELECT ep_json, prop_json, sp_json INTO exp_rec
  FROM ug_mvcc.mvcc_snapshots WHERE idx_mode = 'rcr' AND phase = 'inplace_upd';
  IF cur_ep IS DISTINCT FROM exp_rec.ep_json
     OR cur_pr IS DISTINCT FROM exp_rec.prop_json
     OR cur_sp IS DISTINCT FROM exp_rec.sp_json THEN
    RAISE EXCEPTION '[rcr] ROLLBACK TO sp1 did not restore inplace_upd state';
  END IF;
END $$;
ROLLBACK;

-- Confirm full ROLLBACK restored exact baseline
DO $$
DECLARE
  cur_ep jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  cur_pr jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  cur_sp jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());
  exp_rec record;
BEGIN
  SELECT ep_json, prop_json, sp_json INTO exp_rec
  FROM ug_mvcc.mvcc_snapshots WHERE idx_mode = 'rcr' AND phase = 'baseline';
  IF cur_ep IS DISTINCT FROM exp_rec.ep_json
     OR cur_pr IS DISTINCT FROM exp_rec.prop_json
     OR cur_sp IS DISTINCT FROM exp_rec.sp_json THEN
    RAISE EXCEPTION '[rcr] full ROLLBACK did not restore baseline';
  END IF;
END $$;

-- 1C. REPEATABLE READ + Cursor snapshot while autonomous transaction commits Ustore mutations
BEGIN ISOLATION LEVEL REPEATABLE READ;
DO $$
DECLARE
  c_prop refcursor;
  r record;
  i int;
  c_all jsonb := '[]'::jsonb;
  cur_ep jsonb;
  cur_pr jsonb;
  cur_sp jsonb;
  exp_rec record;
BEGIN
  OPEN c_prop FOR EXECUTE ug_mvcc.q3_prop_sql();
  FOR i IN 1..5 LOOP
    FETCH c_prop INTO r;
    EXIT WHEN NOT FOUND;
    c_all := c_all || json_build_array(row_to_json(r))::jsonb;
  END LOOP;

  -- Concurrent committed Ustore in-place UPDATE + edge DELETE + shortcut INSERT via autonomous txn
  PERFORM ug_mvcc.auto_exec($q$
    UPDATE ug_mvcc.v SET tag = 'UPD_' || id, score = score + 1000 WHERE id <= 40;
    DELETE FROM ug_mvcc.e WHERE src = 1 AND dst = 2;
    INSERT INTO ug_mvcc.e VALUES (99999, 1, 25, 1);
  $q$);

  -- Inside RR transaction, graph queries and remaining cursor rows MUST still read pre-commit Ustore undo!
  cur_ep := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  cur_pr := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  cur_sp := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());

  LOOP
    FETCH c_prop INTO r;
    EXIT WHEN NOT FOUND;
    c_all := c_all || json_build_array(row_to_json(r))::jsonb;
  END LOOP;
  CLOSE c_prop;

  SELECT ep_json, prop_json, sp_json INTO exp_rec
  FROM ug_mvcc.mvcc_snapshots WHERE idx_mode = 'rcr' AND phase = 'baseline';

  IF cur_ep IS DISTINCT FROM exp_rec.ep_json THEN
    RAISE EXCEPTION '[rcr] RR endpoint snapshot broken after concurrent commit';
  END IF;
  IF cur_pr IS DISTINCT FROM exp_rec.prop_json THEN
    RAISE EXCEPTION '[rcr] RR property undo snapshot broken after concurrent commit';
  END IF;
  IF cur_sp IS DISTINCT FROM exp_rec.sp_json THEN
    RAISE EXCEPTION '[rcr] RR graph_paths snapshot broken after concurrent commit';
  END IF;
  IF c_all IS DISTINCT FROM exp_rec.prop_json THEN
    RAISE EXCEPTION '[rcr] cursor snapshot across concurrent commit mismatch';
  END IF;
END $$;
COMMIT;

-- Post-commit fresh snapshot MUST see UPD_ tags, +1000 score, and 1-hop shortcut 1->25
SELECT assert_btree_parity('rcr', 'post_commit');
SELECT record_snap('rcr', 'post_commit',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

DO $$
DECLARE
  v_hops int;
  v_path text;
  v_bad_tag int;
BEGIN
  SELECT hops, vertex_ids::text INTO v_hops, v_path
  FROM graph_paths('g', 'e', 1::bigint, 25::bigint, 1, 10, 'shortest', 'walk', 'out', 1);
  IF v_hops <> 1 OR v_path <> '{1,25}' THEN
    RAISE EXCEPTION '[rcr] expected 1-hop shortcut [1,25], got hops=% path=%', v_hops, v_path;
  END IF;
  EXECUTE 'SELECT count(*) FROM (' || ug_mvcc.q3_prop_sql() || ') s WHERE id <= 40 AND tag NOT LIKE ''UPD_%'''
    INTO v_bad_tag;
  IF v_bad_tag <> 0 THEN
    RAISE EXCEPTION '[rcr] updated Ustore tag not visible (% stale rows)', v_bad_tag;
  END IF;
END $$;

-- 1D. Graph statistics collection + prepared plan invalidation + REINDEX invalidation
DO $$
BEGIN
  EXECUTE 'PREPARE p3 AS ' || ug_mvcc.q3_ep_sql();
END $$;

DO $$
DECLARE
  r_before jsonb;
  r_after_stat jsonb;
  r_after_reindex jsonb;
  v_stat_id oid;
  v_scope jsonb;
  v_collect jsonb;
  v_read jsonb;
  v_opts jsonb := '{"mode":"full","seed":1,"vertex_sample_target":64,"strata":4,"heavy_hitter_limit":8,"max_scan_pages":10000,"max_examined_entries":100000,"max_bindings":10000,"max_entries_per_seed":1000,"max_memory_bytes":1048576,"max_payload_bytes":65536,"max_profiles":64,"deadline_ms":10000,"lock_timeout_ms":5000,"throttle_delay_ms":0}'::jsonb;
BEGIN
  r_before := ug_mvcc.exec_json_rows('EXECUTE p3');

  v_scope := pg_graph_statistic_scope(
    format('{"catalog_provider_oid":0,"graph_oid":%s,"edge_element_oid":%s,"index_relid":0,"effective_role":%s,"endpoint_domain":%s,"scope_kind":1,"direction":1,"path_mode":1,"result_mode":1,"catalog_generation":1,"security_generation":1,"build_generation":0,"semantic_fingerprint":0}',
      'ug_mvcc.g'::regclass::oid,
      (SELECT oid FROM pg_propgraph_element WHERE pgepgid = 'ug_mvcc.g'::regclass::oid AND pgekind = 'e' LIMIT 1),
      (SELECT oid FROM pg_authid WHERE rolname = current_user),
      'ug_mvcc.e'::regclass::oid
    )::jsonb
  );
  v_stat_id := pg_graph_statistic_create(v_scope, '{}'::jsonb);

  v_collect := pg_graph_statistic_collect(v_stat_id, v_opts);
  IF v_collect IS NULL THEN
    RAISE EXCEPTION '[rcr] pg_graph_statistic_collect returned NULL';
  END IF;

  v_read := pg_graph_statistic_read(v_stat_id, v_scope);
  IF v_read IS NULL THEN
    RAISE EXCEPTION '[rcr] pg_graph_statistic_read returned NULL';
  END IF;

  r_after_stat := ug_mvcc.exec_json_rows('EXECUTE p3');
  IF r_before IS DISTINCT FROM r_after_stat THEN
    RAISE EXCEPTION '[rcr] prepared query mismatch after pg_graph_statistic_collect';
  END IF;

  EXECUTE 'REINDEX INDEX ug_mvcc.e_src';
  EXECUTE 'REINDEX INDEX ug_mvcc.e_dst';
  r_after_reindex := ug_mvcc.exec_json_rows('EXECUTE p3');
  IF r_before IS DISTINCT FROM r_after_reindex THEN
    RAISE EXCEPTION '[rcr] prepared query mismatch after REINDEX';
  END IF;

  PERFORM pg_graph_statistic_drop(v_stat_id);
END $$;
DEALLOCATE p3;

-- ============================================================================
-- PASS 2: UBTree PCR (WITH (index_type = pcr))
-- ============================================================================
SELECT reset_data();
DROP INDEX e_src, e_dst;
CREATE INDEX e_src ON e USING ubtree (src) INCLUDE (dst, id) WITH (index_type = pcr);
CREATE INDEX e_dst ON e USING ubtree (dst) INCLUDE (src, id) WITH (index_type = pcr);
ANALYZE v;
ANALYZE e;

-- Confirm UBTree PCR
SELECT c.relname, am.amname, c.reloptions
FROM pg_class c
JOIN pg_namespace ns ON ns.oid = c.relnamespace
LEFT JOIN pg_am am ON am.oid = c.relam
WHERE ns.nspname = 'ug_mvcc'
  AND c.relname IN ('e_src', 'e_dst')
ORDER BY c.relname;

-- 2A. Baseline & btree on/off parity
SELECT assert_btree_parity('pcr', 'baseline');
SELECT record_snap('pcr', 'baseline',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

-- 2B. Ustore in-place UPDATE + DELETE + INSERT + nested SAVEPOINT + ROLLBACK
BEGIN;
UPDATE v SET score = score + 100 WHERE id <= 40;
SELECT assert_btree_parity('pcr', 'inplace_upd');
SELECT record_snap('pcr', 'inplace_upd',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

SAVEPOINT sp1;
UPDATE v SET tag = repeat('LONG_TAG_', 8) || id WHERE id <= 40;
DELETE FROM e WHERE src = 1 AND dst = 2;
INSERT INTO e VALUES (99999, 1, 25, 1);
SELECT assert_btree_parity('pcr', 'sp1_expanded');
SELECT record_snap('pcr', 'sp1_expanded',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

SAVEPOINT sp2;
DELETE FROM v WHERE id IN (2, 3, 4);
SELECT assert_btree_parity('pcr', 'sp2_deleted_v');
SELECT record_snap('pcr', 'sp2_deleted_v',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

ROLLBACK TO SAVEPOINT sp2;
DO $$
DECLARE
  cur_ep jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  cur_pr jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  cur_sp jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());
  exp_rec record;
BEGIN
  SELECT ep_json, prop_json, sp_json INTO exp_rec
  FROM ug_mvcc.mvcc_snapshots WHERE idx_mode = 'pcr' AND phase = 'sp1_expanded';
  IF cur_ep IS DISTINCT FROM exp_rec.ep_json
     OR cur_pr IS DISTINCT FROM exp_rec.prop_json
     OR cur_sp IS DISTINCT FROM exp_rec.sp_json THEN
    RAISE EXCEPTION '[pcr] ROLLBACK TO sp2 did not restore sp1 state';
  END IF;
END $$;

ROLLBACK TO SAVEPOINT sp1;
DO $$
DECLARE
  cur_ep jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  cur_pr jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  cur_sp jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());
  exp_rec record;
BEGIN
  SELECT ep_json, prop_json, sp_json INTO exp_rec
  FROM ug_mvcc.mvcc_snapshots WHERE idx_mode = 'pcr' AND phase = 'inplace_upd';
  IF cur_ep IS DISTINCT FROM exp_rec.ep_json
     OR cur_pr IS DISTINCT FROM exp_rec.prop_json
     OR cur_sp IS DISTINCT FROM exp_rec.sp_json THEN
    RAISE EXCEPTION '[pcr] ROLLBACK TO sp1 did not restore inplace_upd state';
  END IF;
END $$;
ROLLBACK;

DO $$
DECLARE
  cur_ep jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  cur_pr jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  cur_sp jsonb := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());
  exp_rec record;
BEGIN
  SELECT ep_json, prop_json, sp_json INTO exp_rec
  FROM ug_mvcc.mvcc_snapshots WHERE idx_mode = 'pcr' AND phase = 'baseline';
  IF cur_ep IS DISTINCT FROM exp_rec.ep_json
     OR cur_pr IS DISTINCT FROM exp_rec.prop_json
     OR cur_sp IS DISTINCT FROM exp_rec.sp_json THEN
    RAISE EXCEPTION '[pcr] full ROLLBACK did not restore baseline';
  END IF;
END $$;

-- 2C. REPEATABLE READ + Cursor snapshot across concurrent autonomous commit
BEGIN ISOLATION LEVEL REPEATABLE READ;
DO $$
DECLARE
  c_prop refcursor;
  r record;
  i int;
  c_all jsonb := '[]'::jsonb;
  cur_ep jsonb;
  cur_pr jsonb;
  cur_sp jsonb;
  exp_rec record;
BEGIN
  OPEN c_prop FOR EXECUTE ug_mvcc.q3_prop_sql();
  FOR i IN 1..5 LOOP
    FETCH c_prop INTO r;
    EXIT WHEN NOT FOUND;
    c_all := c_all || json_build_array(row_to_json(r))::jsonb;
  END LOOP;

  PERFORM ug_mvcc.auto_exec($q$
    UPDATE ug_mvcc.v SET tag = 'UPD_' || id, score = score + 1000 WHERE id <= 40;
    DELETE FROM ug_mvcc.e WHERE src = 1 AND dst = 2;
    INSERT INTO ug_mvcc.e VALUES (99999, 1, 25, 1);
  $q$);

  cur_ep := ug_mvcc.exec_json_rows(ug_mvcc.q3_ep_sql());
  cur_pr := ug_mvcc.exec_json_rows(ug_mvcc.q3_prop_sql());
  cur_sp := ug_mvcc.exec_json_rows(ug_mvcc.q_sp_sql());

  LOOP
    FETCH c_prop INTO r;
    EXIT WHEN NOT FOUND;
    c_all := c_all || json_build_array(row_to_json(r))::jsonb;
  END LOOP;
  CLOSE c_prop;

  SELECT ep_json, prop_json, sp_json INTO exp_rec
  FROM ug_mvcc.mvcc_snapshots WHERE idx_mode = 'pcr' AND phase = 'baseline';

  IF cur_ep IS DISTINCT FROM exp_rec.ep_json THEN
    RAISE EXCEPTION '[pcr] RR endpoint snapshot broken after concurrent commit';
  END IF;
  IF cur_pr IS DISTINCT FROM exp_rec.prop_json THEN
    RAISE EXCEPTION '[pcr] RR property undo snapshot broken after concurrent commit';
  END IF;
  IF cur_sp IS DISTINCT FROM exp_rec.sp_json THEN
    RAISE EXCEPTION '[pcr] RR graph_paths snapshot broken after concurrent commit';
  END IF;
  IF c_all IS DISTINCT FROM exp_rec.prop_json THEN
    RAISE EXCEPTION '[pcr] cursor snapshot across concurrent commit mismatch';
  END IF;
END $$;
COMMIT;

SELECT assert_btree_parity('pcr', 'post_commit');
SELECT record_snap('pcr', 'post_commit',
  exec_json_rows(q3_ep_sql()), exec_json_rows(q3_prop_sql()), exec_json_rows(q_sp_sql()));

DO $$
DECLARE
  v_hops int;
  v_path text;
  v_bad_tag int;
BEGIN
  SELECT hops, vertex_ids::text INTO v_hops, v_path
  FROM graph_paths('g', 'e', 1::bigint, 25::bigint, 1, 10, 'shortest', 'walk', 'out', 1);
  IF v_hops <> 1 OR v_path <> '{1,25}' THEN
    RAISE EXCEPTION '[pcr] expected 1-hop shortcut [1,25], got hops=% path=%', v_hops, v_path;
  END IF;
  EXECUTE 'SELECT count(*) FROM (' || ug_mvcc.q3_prop_sql() || ') s WHERE id <= 40 AND tag NOT LIKE ''UPD_%'''
    INTO v_bad_tag;
  IF v_bad_tag <> 0 THEN
    RAISE EXCEPTION '[pcr] updated Ustore tag not visible (% stale rows)', v_bad_tag;
  END IF;
END $$;

-- 2D. Graph statistics collection + prepared plan invalidation + REINDEX invalidation (PCR)
DO $$
BEGIN
  EXECUTE 'PREPARE p3 AS ' || ug_mvcc.q3_ep_sql();
END $$;

DO $$
DECLARE
  r_before jsonb;
  r_after_stat jsonb;
  r_after_reindex jsonb;
  v_stat_id oid;
  v_scope jsonb;
  v_collect jsonb;
  v_read jsonb;
  v_opts jsonb := '{"mode":"full","seed":1,"vertex_sample_target":64,"strata":4,"heavy_hitter_limit":8,"max_scan_pages":10000,"max_examined_entries":100000,"max_bindings":10000,"max_entries_per_seed":1000,"max_memory_bytes":1048576,"max_payload_bytes":65536,"max_profiles":64,"deadline_ms":10000,"lock_timeout_ms":5000,"throttle_delay_ms":0}'::jsonb;
BEGIN
  r_before := ug_mvcc.exec_json_rows('EXECUTE p3');

  v_scope := pg_graph_statistic_scope(
    format('{"catalog_provider_oid":0,"graph_oid":%s,"edge_element_oid":%s,"index_relid":0,"effective_role":%s,"endpoint_domain":%s,"scope_kind":1,"direction":1,"path_mode":1,"result_mode":1,"catalog_generation":1,"security_generation":1,"build_generation":0,"semantic_fingerprint":0}',
      'ug_mvcc.g'::regclass::oid,
      (SELECT oid FROM pg_propgraph_element WHERE pgepgid = 'ug_mvcc.g'::regclass::oid AND pgekind = 'e' LIMIT 1),
      (SELECT oid FROM pg_authid WHERE rolname = current_user),
      'ug_mvcc.e'::regclass::oid
    )::jsonb
  );
  v_stat_id := pg_graph_statistic_create(v_scope, '{}'::jsonb);

  v_collect := pg_graph_statistic_collect(v_stat_id, v_opts);
  IF v_collect IS NULL THEN
    RAISE EXCEPTION '[pcr] pg_graph_statistic_collect returned NULL';
  END IF;

  v_read := pg_graph_statistic_read(v_stat_id, v_scope);
  IF v_read IS NULL THEN
    RAISE EXCEPTION '[pcr] pg_graph_statistic_read returned NULL';
  END IF;

  r_after_stat := ug_mvcc.exec_json_rows('EXECUTE p3');
  IF r_before IS DISTINCT FROM r_after_stat THEN
    RAISE EXCEPTION '[pcr] prepared query mismatch after pg_graph_statistic_collect';
  END IF;

  EXECUTE 'REINDEX INDEX ug_mvcc.e_src';
  EXECUTE 'REINDEX INDEX ug_mvcc.e_dst';
  r_after_reindex := ug_mvcc.exec_json_rows('EXECUTE p3');
  IF r_before IS DISTINCT FROM r_after_reindex THEN
    RAISE EXCEPTION '[pcr] prepared query mismatch after REINDEX';
  END IF;

  PERFORM pg_graph_statistic_drop(v_stat_id);
END $$;
DEALLOCATE p3;

-- ============================================================================
-- PASS 3: Full RCR vs PCR Parity across all 5 phases
-- ============================================================================
DO $$
DECLARE
  v_cnt int;
  v_diff int;
BEGIN
  SELECT count(*) INTO v_cnt FROM ug_mvcc.mvcc_snapshots;
  IF v_cnt <> 10 THEN
    RAISE EXCEPTION 'expected 10 snapshot rows (5 phases x 2 modes), got %', v_cnt;
  END IF;

  SELECT count(*) INTO v_diff
  FROM ug_mvcc.mvcc_snapshots r
  JOIN ug_mvcc.mvcc_snapshots p ON p.phase = r.phase AND p.idx_mode = 'pcr'
  WHERE r.idx_mode = 'rcr'
    AND (r.ep_json IS DISTINCT FROM p.ep_json
         OR r.prop_json IS DISTINCT FROM p.prop_json
         OR r.sp_json IS DISTINCT FROM p.sp_json);
  IF v_diff <> 0 THEN
    RAISE EXCEPTION 'RCR vs PCR parity failed on % phases', v_diff;
  END IF;
END $$;

SELECT r.phase,
       jsonb_array_length(r.ep_json) AS ep_rows,
       jsonb_array_length(r.prop_json) AS prop_rows,
       r.sp_json AS shortest_path,
       (r.ep_json = p.ep_json AND r.prop_json = p.prop_json AND r.sp_json = p.sp_json) AS rcr_pcr_exact
FROM ug_mvcc.mvcc_snapshots r
JOIN ug_mvcc.mvcc_snapshots p ON p.phase = r.phase AND p.idx_mode = 'pcr'
WHERE r.idx_mode = 'rcr'
ORDER BY r.phase;

\c regression
DROP DATABASE graph_ustore_mvcc_db;
