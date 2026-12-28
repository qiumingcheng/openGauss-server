--
-- graph_ustore_p8_m6_matrix: Permanent P8 commercial-grade regression for M6
-- bidirectional meet, multi-batch work_mem='64kB' exact batch boundaries,
-- RCR/PCR covering & non-covering & ASC/DESC & int2/int4/int8/INT64_MIN/MAX,
-- SAVEPOINT/PREPARE/REINDEX/DDL reuse, and deterministic autonomous-transaction
-- regressions for Bug #P8-003 (PCR CR-page duplicate) and Bug #P8-006 (PCR RR
-- missing row after prune+split).
--
CREATE DATABASE graph_ustore_p8_m6_db DBCOMPATIBILITY 'PG';
\c graph_ustore_p8_m6_db

SET statement_timeout = '30s';
SET lockwait_timeout = '10s';
SET enable_default_ustore_table = on;
SET enable_graph_btree = on;
SET enable_graph_idp = on;
SET enable_codegen = off;
SET client_min_messages = warning;

CREATE SCHEMA p8_m6;
SET search_path = p8_m6, pg_catalog;

CREATE FUNCTION auto_exec(q text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
  EXECUTE q;
END $$;

-- Helper: assert btree vs relational bag-identical multiset for M6 midpoint query
CREATE FUNCTION assert_m6_parity(tag text, src_id bigint, dst_id bigint, exp_total bigint)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
  q_bt text := format(
    'SELECT midpoint, count(*) AS cnt FROM ('
    '/*+ GraphRoute(btree) */ SELECT * FROM GRAPH_TABLE(g MATCH '
    '(v0 IS v WHERE v0.id=%s)-[e1 IS e]->(v1 IS v)-[e2 IS e]->(v2 IS v)'
    '-[e3 IS e]->(v3 IS v)-[e4 IS e]->(v4 IS v)-[e5 IS e]->(v5 IS v)'
    '-[e6 IS e]->(v6 IS v WHERE v6.id=%s) COLUMNS(v3.id AS midpoint)) gt'
    ') s GROUP BY midpoint ORDER BY midpoint', src_id, dst_id);
  q_rel text := format(
    'SELECT midpoint, count(*) AS cnt FROM ('
    '/*+ GraphRoute(relational) */ SELECT * FROM GRAPH_TABLE(g MATCH '
    '(v0 IS v WHERE v0.id=%s)-[e1 IS e]->(v1 IS v)-[e2 IS e]->(v2 IS v)'
    '-[e3 IS e]->(v3 IS v)-[e4 IS e]->(v4 IS v)-[e5 IS e]->(v5 IS v)'
    '-[e6 IS e]->(v6 IS v WHERE v6.id=%s) COLUMNS(v3.id AS midpoint)) gt'
    ') s GROUP BY midpoint ORDER BY midpoint', src_id, dst_id);
  bt_res text;
  rel_res text;
  bt_sum bigint;
BEGIN
  SET LOCAL enable_graph_btree = on;
  SET LOCAL enable_graph_idp = on;
  EXECUTE 'SELECT coalesce(string_agg(midpoint||'':''||cnt, '','' ORDER BY midpoint), ''''), coalesce(sum(cnt),0) FROM (' || q_bt || ') x'
    INTO bt_res, bt_sum;
  SET LOCAL enable_graph_btree = off;
  SET LOCAL work_mem = '4MB';
  EXECUTE 'SELECT coalesce(string_agg(midpoint||'':''||cnt, '','' ORDER BY midpoint), '''') FROM (' || q_rel || ') x'
    INTO rel_res;
  IF bt_res IS DISTINCT FROM rel_res THEN
    RAISE EXCEPTION '[%] M6 parity mismatch: btree=% rel=%', tag, bt_res, rel_res;
  END IF;
  IF exp_total IS NOT NULL AND bt_sum <> exp_total THEN
    RAISE EXCEPTION '[%] M6 total mismatch: got=% exp=% detail=%', tag, bt_sum, exp_total, bt_res;
  END IF;
  RETURN tag || ': ' || bt_res;
END $$;

-- 1) M6 matrix across RCR/PCR, covering/non-covering, ASC/DESC, int2/int4/int8
DO $$
DECLARE
  cfg record;
  plan_txt text;
  r_txt text;
BEGIN
  FOR cfg IN
    SELECT * FROM (VALUES
      ('rcr_cov',       'bigint',   'rcr', true,  'ASC'),
      ('pcr_cov',       'bigint',   'pcr', true,  'ASC'),
      ('rcr_nocov',     'bigint',   'rcr', false, 'ASC'),
      ('pcr_nocov',     'bigint',   'pcr', false, 'ASC'),
      ('rcr_desc_cov',  'bigint',   'rcr', true,  'DESC'),
      ('pcr_desc_cov',  'bigint',   'pcr', true,  'DESC'),
      ('rcr_int4_cov',  'integer',  'rcr', true,  'ASC'),
      ('pcr_int2_cov',  'smallint', 'pcr', true,  'ASC')
    ) AS t(name, ktype, idx_type, is_cov, ord)
  LOOP
    EXECUTE 'DROP PROPERTY GRAPH IF EXISTS g';
    EXECUTE 'DROP TABLE IF EXISTS e, v';
    EXECUTE format('CREATE TABLE v(id %s NOT NULL, tag text) WITH (storage_type=ustore)', cfg.ktype);
    EXECUTE format('CREATE UNIQUE INDEX v_pk ON v USING ubtree(id %s) WITH (index_type=%s)', cfg.ord, cfg.idx_type);
    EXECUTE format('CREATE TABLE e(id %s NOT NULL, src %s NOT NULL, dst %s NOT NULL) WITH (storage_type=ustore)',
                   cfg.ktype, cfg.ktype, cfg.ktype);
    EXECUTE format('CREATE UNIQUE INDEX e_pk ON e USING ubtree(id) WITH (index_type=%s)', cfg.idx_type);
    IF cfg.is_cov THEN
      EXECUTE format('CREATE INDEX e_src ON e USING ubtree(src %s) INCLUDE(dst, id) WITH (index_type=%s)', cfg.ord, cfg.idx_type);
      EXECUTE format('CREATE INDEX e_dst ON e USING ubtree(dst %s) INCLUDE(src, id) WITH (index_type=%s)', cfg.ord, cfg.idx_type);
    ELSE
      EXECUTE format('CREATE INDEX e_src ON e USING ubtree(src %s) WITH (index_type=%s)', cfg.ord, cfg.idx_type);
      EXECUTE format('CREATE INDEX e_dst ON e USING ubtree(dst %s) WITH (index_type=%s)', cfg.ord, cfg.idx_type);
    END IF;
    EXECUTE 'CREATE PROPERTY GRAPH g VERTEX TABLES(v KEY(id)) EDGE TABLES(e KEY(id) SOURCE KEY(src) REFERENCES v(id) DESTINATION KEY(dst) REFERENCES v(id))';

    -- Diamond + parallel edges + self-loop + dangling edges (missing v=99) + negative keys
    EXECUTE 'INSERT INTO v VALUES (-10,''n''),(-9,''n''),(-8,''n''),(-7,''n''),(-6,''n''),(-5,''n''),(-4,''n''),(1,''a''),(2,''b''),(3,''c''),(4,''m1''),(5,''m2''),(6,''d''),(7,''e''),(8,''f'')';
    EXECUTE 'INSERT INTO e VALUES
      (1,1,2),(2,1,2),(3,2,3),(4,3,4),(5,3,5),(6,3,5),
      (7,4,6),(8,5,6),(9,5,6),(10,6,7),(11,7,8),(12,7,8),
      (13,4,4),(14,3,99),(15,99,6),
      (20,-10,-9),(21,-9,-8),(22,-8,-7),(23,-7,-6),(24,-6,-5),(25,-5,-4)';

    -- Verify target plan hits Graph Meet
    plan_txt := '';
    FOR r_txt IN EXECUTE
      'EXPLAIN (COSTS OFF) /*+ GraphRoute(btree) */ SELECT * FROM GRAPH_TABLE(g MATCH '
      '(v0 IS v WHERE v0.id=1)-[e1 IS e]->(v1 IS v)-[e2 IS e]->(v2 IS v)'
      '-[e3 IS e]->(v3 IS v)-[e4 IS e]->(v4 IS v)-[e5 IS e]->(v5 IS v)'
      '-[e6 IS e]->(v6 IS v WHERE v6.id=8) COLUMNS(v3.id AS midpoint)) gt'
    LOOP
      plan_txt := plan_txt || r_txt || E'\n';
    END LOOP;
    IF plan_txt NOT LIKE '%Graph Meet Position%' THEN
      RAISE EXCEPTION '[%] expected Graph Meet Position plan, got: %', cfg.name, plan_txt;
    END IF;
    -- Direct parity checks: diamond+parallel (1->8: m=4 => 2*1*1*1*1*2=4; m=5 => 2*1*2*2*1*2=16; total=20)
    r_txt := assert_m6_parity(cfg.name || ':diamond', 1, 8, 20);
    r_txt := assert_m6_parity(cfg.name || ':neg', -10, -4, 1);
    r_txt := assert_m6_parity(cfg.name || ':absent_start', 777, 8, 0);
    r_txt := assert_m6_parity(cfg.name || ':absent_end', 1, 777, 0);
  END LOOP;
END $$;
SELECT 'PASS 1: M6 8-configuration matrix (RCR/PCR, cov/nocov, ASC/DESC, int2/int4/int8)' AS status;

-- 2) Exact INT64_MIN / INT64_MAX + Multi-batch 64kB exact batch boundary counts (2729, 2730, 2731, 5460, 5461)
DROP PROPERTY GRAPH IF EXISTS g;
DROP TABLE IF EXISTS e, v;
CREATE TABLE v(id bigint NOT NULL) WITH (storage_type=ustore);
CREATE UNIQUE INDEX v_pk ON v USING ubtree(id) WITH (index_type=pcr);
CREATE TABLE e(id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL) WITH (storage_type=ustore);
CREATE UNIQUE INDEX e_pk ON e USING ubtree(id) WITH (index_type=pcr);
CREATE INDEX e_src ON e USING ubtree(src) INCLUDE(dst, id) WITH (index_type=pcr);
CREATE INDEX e_dst ON e USING ubtree(dst) INCLUDE(src, id) WITH (index_type=pcr);
CREATE PROPERTY GRAPH g VERTEX TABLES(v KEY(id)) EDGE TABLES(e KEY(id) SOURCE KEY(src) REFERENCES v(id) DESTINATION KEY(dst) REFERENCES v(id));

INSERT INTO v VALUES
  (-9223372036854775808), (-1), (0), (1), (2), (3), (9223372036854775807);
INSERT INTO e VALUES
  (1, -9223372036854775808, -1), (2, -1, 0), (3, 0, 1),
  (4, 1, 2), (5, 2, 3), (6, 3, 9223372036854775807);
ANALYZE v; ANALYZE e;
SELECT assert_m6_parity('pcr:int64_min_max', -9223372036854775808, 9223372036854775807, 1);

-- Multi-batch boundary check: 2729/2730 (1 batch), 2731/5460 (2 batches), 5461 (3 batches) under work_mem='64kB'
CREATE FUNCTION setup_multibatch(n_right int) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  q_cnt int := div(n_right, 10);
  r_cnt int := n_right % 10;
BEGIN
  TRUNCATE p8_m6.v, p8_m6.e;
  INSERT INTO p8_m6.v VALUES (1),(2),(3),(10),(11),(20),(21),(30),(31),(40);
  INSERT INTO p8_m6.e VALUES (1,1,2),(2,1,2),(3,2,3),(4,3,10),(5,3,11),(6,3,12);
  INSERT INTO p8_m6.e SELECT 100 + g, 10, 20 FROM generate_series(1, 10) g;
  INSERT INTO p8_m6.e SELECT 200 + g, 20, 30 FROM generate_series(1, q_cnt) g;
  INSERT INTO p8_m6.e VALUES (1000, 30, 40);
  IF r_cnt > 0 THEN
    INSERT INTO p8_m6.e VALUES (1001, 11, 21), (1002, 31, 40);
    INSERT INTO p8_m6.e SELECT 2000 + g, 21, 31 FROM generate_series(1, r_cnt) g;
  END IF;
END $$;

CREATE FUNCTION check_multibatch(n_right int, exp_b int) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  line text;
  got_batches int := NULL;
BEGIN
  SET LOCAL work_mem = '64kB';
  SET LOCAL enable_graph_btree = on;
  SET LOCAL enable_graph_idp = on;
  FOR line IN EXECUTE
    'EXPLAIN (ANALYZE, COSTS OFF) /*+ GraphRoute(btree) */ SELECT * FROM GRAPH_TABLE(g MATCH '
    '(v0 IS v WHERE v0.id=1)-[e1 IS e]->(v1 IS v)-[e2 IS e]->(v2 IS v)'
    '-[e3 IS e]->(v3 IS v)-[e4 IS e]->(v4 IS v)-[e5 IS e]->(v5 IS v)'
    '-[e6 IS e]->(v6 IS v WHERE v6.id=40) COLUMNS(v3.id AS midpoint)) gt'
  LOOP
    IF line LIKE '%Graph Meet Batches:%' THEN
      got_batches := trim(split_part(line, 'Graph Meet Batches:', 2))::int;
    END IF;
  END LOOP;
  IF got_batches IS DISTINCT FROM exp_b THEN
    RAISE EXCEPTION 'n_right=% expected % batches, got %', n_right, exp_b, got_batches;
  END IF;
  PERFORM p8_m6.assert_m6_parity('pcr:multibatch_' || n_right, 1, 40, 2 * n_right);
END $$;

SELECT setup_multibatch(2729); ANALYZE v; ANALYZE e; SELECT check_multibatch(2729, 1);
SELECT setup_multibatch(2730); ANALYZE v; ANALYZE e; SELECT check_multibatch(2730, 1);
SELECT setup_multibatch(2731); ANALYZE v; ANALYZE e; SELECT check_multibatch(2731, 2);
SELECT setup_multibatch(5460); ANALYZE v; ANALYZE e; SELECT check_multibatch(5460, 2);
SELECT setup_multibatch(5461); ANALYZE v; ANALYZE e; SELECT check_multibatch(5461, 3);
SELECT 'PASS 2: INT64_MIN/MAX and exact work_mem=64kB multi-batch boundaries (2729..5461)' AS status;

-- 3) Deterministic Regression for Bug #P8-003 (PCR CR-page dup after rollback/prune)
--    AND Bug #P8-006 (PCR RR missing row 9002 after prune+split) + PREPARE/REINDEX/SAVEPOINT
TRUNCATE v, e;
INSERT INTO v SELECT g FROM generate_series(1, 19) g;
INSERT INTO e VALUES (1,1,2),(2,1,2),(3,2,3),(4,3,4),(5,3,5),(6,4,6),(7,5,6),(8,6,7),(9,7,8);
INSERT INTO e SELECT 99 + g, 6, 7 FROM generate_series(1, 300) g;
INSERT INTO e SELECT 399 + g, 7, 8 FROM generate_series(1, 10) g;
ANALYZE v; ANALYZE e;

BEGIN;
UPDATE e SET dst = 5 WHERE id = 4;
UPDATE e SET src = 5 WHERE id = 6;
DELETE FROM v WHERE id = 4;
INSERT INTO e VALUES (9001, 3, 5), (9002, 5, 6);
SAVEPOINT sp_drop;
DELETE FROM e WHERE id = 1;
DELETE FROM v WHERE id = 5;
ROLLBACK TO SAVEPOINT sp_drop;
SELECT assert_m6_parity('pcr:uncommitted_after_savepoint', 1, 8, 59598);
COMMIT;

ANALYZE v; ANALYZE e;
REINDEX TABLE e;
INSERT INTO e VALUES (9500, 3, 5);
DROP INDEX e_src;
CREATE INDEX e_src ON e USING ubtree(src) INCLUDE(dst, id) WITH (index_type=pcr);

-- PREPARE / EXECUTE reuse across work_mem, ANALYZE, REINDEX, DROP/CREATE INDEX (cov <-> nocov)
PREPARE p8_m6_prep(bigint, bigint) AS
/*+ GraphRoute(btree) */ SELECT count(*) FROM GRAPH_TABLE(g MATCH
  (v0 IS v WHERE v0.id=$1)-[e1 IS e]->(v1 IS v)-[e2 IS e]->(v2 IS v)
  -[e3 IS e]->(v3 IS v)-[e4 IS e]->(v4 IS v)-[e5 IS e]->(v5 IS v)
  -[e6 IS e]->(v6 IS v WHERE v6.id=$2) COLUMNS(v3.id AS midpoint)) gt;

DO $$
DECLARE
  step int;
  got_cnt bigint;
BEGIN
  FOR step IN 1..10 LOOP
    IF step = 6 THEN SET LOCAL work_mem = '16MB';
    ELSIF step = 7 THEN EXECUTE 'REINDEX TABLE e';
    ELSIF step = 8 THEN
      EXECUTE 'DROP INDEX e_src';
      EXECUTE 'CREATE INDEX e_src ON e USING ubtree(src) WITH (index_type=pcr)';
    ELSIF step = 9 THEN
      EXECUTE 'DROP INDEX e_src';
      EXECUTE 'CREATE INDEX e_src ON e USING ubtree(src) INCLUDE(dst, id) WITH (index_type=pcr)';
    END IF;
    EXECUTE 'EXECUTE p8_m6_prep(1, 8)' INTO got_cnt;
    IF got_cnt <> 79464 THEN
      RAISE EXCEPTION 'PREPARE step % expected 79464 got %', step, got_cnt;
    END IF;
  END LOOP;
END $$;
DEALLOCATE p8_m6_prep;
SELECT 'PASS 3: PREPARE/EXECUTE across 10 steps (work_mem, REINDEX, covering<->non-covering)' AS status;

-- Deterministic REPEATABLE READ + autonomous committed PCR prune/split/rollback stress
-- Exercises BOTH Bug #P8-003 (aborted delete rollback + CR page restore) and
-- Bug #P8-006 (repeated DELETE+INSERT 9002 forcing PCR leaf split while RR snapshot is open)!
BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL work_mem = '64kB';
SELECT assert_m6_parity('pcr:rr_before_auto_churn', 1, 8, 79464);

DO $$
DECLARE
  k int;
  ios_ids text;
  isc_ids text;
  seq_ids text;
  gp_ids text;
BEGIN
  FOR k IN 1..60 LOOP
    IF k % 5 = 0 THEN
      -- Aborted delete+insert (Bug #P8-003 CR-page rollback/restore pressure)
      BEGIN
        PERFORM p8_m6.auto_exec('DELETE FROM p8_m6.e WHERE id = 9002; INSERT INTO p8_m6.e VALUES (9002, 5, 6); SELECT 1/0;');
      EXCEPTION WHEN division_by_zero THEN
        NULL;
      END;
    ELSE
      -- 5 committed delete+insert cycles per txn = 240+ committed cycles (Bug #P8-006 PCR prune+split gap pressure)
      PERFORM p8_m6.auto_exec(format(
        'UPDATE p8_m6.e SET dst = %s WHERE id = 9001; '
        'DELETE FROM p8_m6.e WHERE id = 9002; INSERT INTO p8_m6.e VALUES (9002, 5, 6); '
        'DELETE FROM p8_m6.e WHERE id = 9002; INSERT INTO p8_m6.e VALUES (9002, 5, 6); '
        'DELETE FROM p8_m6.e WHERE id = 9002; INSERT INTO p8_m6.e VALUES (9002, 5, 6); '
        'DELETE FROM p8_m6.e WHERE id = 9002; INSERT INTO p8_m6.e VALUES (9002, 5, 6); '
        'DELETE FROM p8_m6.e WHERE id = 9002; INSERT INTO p8_m6.e VALUES (9002, 5, 6);',
        CASE WHEN k % 2 = 0 THEN 5 ELSE 6 END));
    END IF;
  END LOOP;

  -- In the SAME RR snapshot: verify M6 on == off == 79464 AND exact src=5 rows across IOS/ISC/SEQ/graph_paths!
  PERFORM p8_m6.assert_m6_parity('pcr:rr_after_300_auto_churn', 1, 8, 79464);

  SET LOCAL enable_opfusion = off;
  SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
  SET LOCAL enable_indexonlyscan = on; SET LOCAL enable_indexscan = off;
  SELECT string_agg(id::text, ',' ORDER BY id) INTO ios_ids FROM p8_m6.e WHERE src = 5;

  SET LOCAL enable_indexonlyscan = off; SET LOCAL enable_indexscan = on;
  SELECT string_agg(id::text, ',' ORDER BY id) INTO isc_ids FROM p8_m6.e WHERE src = 5;

  SET LOCAL enable_indexscan = off; SET LOCAL enable_seqscan = on;
  SELECT string_agg(id::text, ',' ORDER BY id) INTO seq_ids FROM p8_m6.e WHERE src = 5;

  SELECT string_agg(edge_ids[1]::text, ',' ORDER BY edge_ids[1]) INTO gp_ids
  FROM graph_paths('p8_m6.g'::regclass, 'e', 5, NULL, 1, 1, 'paths', 'walk', 'out', 1);

  IF ios_ids <> '6,7,9002' OR isc_ids <> '6,7,9002' OR seq_ids <> '6,7,9002' OR gp_ids <> '6,7,9002' THEN
    RAISE EXCEPTION 'PCR RR src=5 mismatch: ios=% isc=% seq=% gp=%', ios_ids, isc_ids, seq_ids, gp_ids;
  END IF;
END $$;
COMMIT;
SELECT 'PASS 4: Deterministic PCR RR + 300 autonomous prune/split/rollback churn (Bug #P8-003 & #P8-006)' AS status;

\c postgres
DROP DATABASE graph_ustore_p8_m6_db;
