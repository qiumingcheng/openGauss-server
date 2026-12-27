--
-- graph_ustore_agg56: COUNT(*) endpoint-set boundary, plan-cache, MVCC/RR,
-- index drop/rebuild (RCR + PCR), role privileges, and Row Level Security checks.
-- Ported from 2026-12-26 agg/boundary.py (all 56 checks + PCR index rebuild check = 57).
--
CREATE DATABASE graph_ustore_agg56_db DBCOMPATIBILITY 'PG';
\c graph_ustore_agg56_db

SET enable_default_ustore_table = on;
SET enable_graph_btree = on;
SET enable_graph_idp = on;
SET enable_codegen = off;
SET client_min_messages = warning;

CREATE SCHEMA agg56;
SET search_path = agg56, pg_catalog;

DROP ROLE IF EXISTS graph_agg56_r;
CREATE ROLE graph_agg56_r PASSWORD 'GraphTest@2026';

CREATE TABLE v(id bigint PRIMARY KEY);
CREATE TABLE e(id bigint PRIMARY KEY, src bigint NOT NULL, dst bigint NOT NULL);
CREATE INDEX ix ON e USING ubtree (src) INCLUDE (dst, id) WITH (index_type = rcr);

INSERT INTO v SELECT generate_series(1, 24);
INSERT INTO e VALUES (1,1,1),(2,1,2),(3,2,2),(4,2,3),(5,3,3),(6,1,2);

CREATE PROPERTY GRAPH g
  VERTEX TABLES (v KEY(id))
  EDGE TABLES (e KEY(id) SOURCE KEY(src) REFERENCES v(id) DESTINATION KEY(dst) REFERENCES v(id));

ANALYZE v;
ANALYZE e;

-- Verify Ustore tables and UBTree index
SELECT c.relname, am.amname, c.reloptions
FROM pg_class c
JOIN pg_namespace ns ON ns.oid = c.relnamespace
LEFT JOIN pg_am am ON am.oid = c.relam
WHERE ns.nspname = 'agg56'
  AND c.relname IN ('v', 'e', 'ix')
ORDER BY c.relname;

CREATE TABLE agg_log (
  seq serial PRIMARY KEY,
  name text UNIQUE NOT NULL,
  kind text NOT NULL,
  fixed_cnt int,
  endpoint_sets boolean,
  direct boolean,
  expect_mode text,
  errcode text
);

CREATE FUNCTION log_agg(
  p_name text, p_kind text, p_fixed int, p_sets boolean, p_direct boolean,
  p_expect text, p_errcode text DEFAULT NULL
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER AS $$
DECLARE
  PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
  INSERT INTO agg56.agg_log(name, kind, fixed_cnt, endpoint_sets, direct, expect_mode, errcode)
  VALUES (p_name, p_kind, p_fixed, p_sets, p_direct, p_expect, p_errcode);
END $$;

CREATE FUNCTION auto_exec(q text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
  EXECUTE q;
END $$;

-- SECURITY INVOKER so SET ROLE, GRANT/REVOKE, and ROW LEVEL SECURITY apply cleanly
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

CREATE FUNCTION verify_agg(
  p_name text,
  p_sql text,
  p_expected jsonb,
  p_expect text DEFAULT 'either'
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  p jsonb;
  v_fixed int;
  v_any_graph int;
  v_sets boolean;
  v_direct boolean;
  v_actual jsonb;
BEGIN
  EXECUTE 'EXPLAIN (VERBOSE, FORMAT JSON) ' || p_sql INTO p;

  WITH RECURSIVE nodes(node) AS (
    SELECT p->0->'Plan'
    UNION ALL
    SELECT child FROM nodes CROSS JOIN LATERAL jsonb_array_elements(node->'Plans') child
  )
  SELECT
    count(*) FILTER (WHERE node->>'Node Type' = 'Graph Expand' AND (node ? 'Graph Stage Model')),
    count(*) FILTER (WHERE node->>'Node Type' = 'Graph Expand'),
    coalesce(bool_or(
      node->>'Node Type' = 'Graph Expand'
      AND (node ? 'Graph Stage Model')
      AND coalesce(node->>'Graph Prefix Representation', '') LIKE 'exact-k WALK endpoint sets%'
    ), false),
    coalesce(bool_or(
      node->>'Node Type' = 'Graph Expand'
      AND (node ? 'Graph Stage Model')
      AND coalesce(node->>'Graph Prefix Representation', '') LIKE 'exact-k WALK endpoint sets%'
      AND (node->>'Graph Enumeration Limited') = 'true'
    ), false)
  INTO v_fixed, v_any_graph, v_sets, v_direct
  FROM nodes;

  v_actual := agg56.exec_json_rows(p_sql);
  IF v_actual IS DISTINCT FROM p_expected THEN
    RAISE EXCEPTION 'agg56 value mismatch [%]: got % expected %', p_name, v_actual, p_expected;
  END IF;

  IF p_expect = 'direct' AND NOT v_direct THEN
    RAISE EXCEPTION 'agg56 [%]: expected direct endpoint-set count, got fixed=% sets=% direct=% plan=%',
      p_name, v_fixed, v_sets, v_direct, p;
  ELSIF p_expect = 'no_set' AND v_sets THEN
    RAISE EXCEPTION 'agg56 [%]: expected no endpoint sets, got fixed=% sets=% direct=%',
      p_name, v_fixed, v_sets, v_direct;
  ELSIF p_expect = 'ordinary' AND (v_fixed > 0 OR v_any_graph > 0) THEN
    RAISE EXCEPTION 'agg56 [%]: expected ordinary relational plan, got fixed=% any_graph=%',
      p_name, v_fixed, v_any_graph;
  ELSIF p_expect = 'no_direct' AND v_direct THEN
    RAISE EXCEPTION 'agg56 [%]: expected no_direct, got direct=true', p_name;
  END IF;

  PERFORM agg56.log_agg(p_name, 'verify', v_fixed, v_sets, v_direct, p_expect, NULL);
END $$;

CREATE FUNCTION expect_error_agg(
  p_name text,
  p_sql text,
  p_code text
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  v_code text;
BEGIN
  BEGIN
    PERFORM agg56.exec_json_rows(p_sql);
    RAISE EXCEPTION 'agg56 [%]: expected error % but succeeded', p_name, p_code;
  EXCEPTION WHEN OTHERS THEN
    v_code := SQLSTATE;
    IF v_code IS DISTINCT FROM p_code THEN
      RAISE EXCEPTION 'agg56 [%]: expected SQLSTATE % got % (%)', p_name, p_code, v_code, SQLERRM;
    END IF;
  END;
  PERFORM agg56.log_agg(p_name, 'error', NULL, NULL, NULL, 'error', v_code);
END $$;

CREATE FUNCTION inner_q() RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT 'SELECT DISTINCT endpoint FROM GRAPH_TABLE(g MATCH (v0 IS v WHERE v0.id=1::bigint)'
         || '-[e1 IS e]->(v1 IS v)-[e2 IS e]->(v2 IS v)-[e3 IS e]->(v3 IS v)'
         || '-[e4 IS e]->(v4 IS v)-[e5 IS e]->(v5 IS v) COLUMNS(v5.id AS endpoint)) gt'
$$;

CREATE FUNCTION count_q(x text) RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT 'SELECT count(*) AS c FROM (' || x || ') t'
$$;

CREATE FUNCTION cnt_exp(n bigint) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
  SELECT json_build_array(json_build_object('c', n))::jsonb
$$;

-- ============================================================================
-- Part 1: 19 core boundary checks
-- ============================================================================
SELECT verify_agg('positive',       count_q(inner_q()),                                              cnt_exp(3),  'direct');
SELECT verify_agg('offset_zero',    count_q(inner_q() || ' OFFSET 0'),                               cnt_exp(3),  'direct');
SELECT verify_agg('nonnull_limit',  count_q(inner_q() || ' LIMIT 2'),                                cnt_exp(2),  'no_set');
SELECT verify_agg('offset_one',     count_q(inner_q() || ' OFFSET 1'),                               cnt_exp(2),  'no_set');
SELECT verify_agg('bag',            count_q(replace(inner_q(), 'SELECT DISTINCT', 'SELECT')),        cnt_exp(31), 'no_set');
SELECT verify_agg('filtered',       replace(count_q(inner_q()), 'count(*)', 'count(*) FILTER (WHERE endpoint>1)'), cnt_exp(2), 'no_set');
SELECT verify_agg('sibling',        count_q(inner_q()) || ' CROSS JOIN (VALUES(1),(2)) x(i)',        cnt_exp(6),  'no_set');
SELECT verify_agg('outer_filter',   count_q(inner_q()) || ' WHERE endpoint<3',                       cnt_exp(2),  'no_set');
SELECT verify_agg('lateral',        replace(count_q(inner_q()), 'FROM (SELECT', 'FROM LATERAL (SELECT'), cnt_exp(3), 'no_set');
SELECT verify_agg('correlated',
  'SELECT x.id, (SELECT count(*) FROM (' || replace(inner_q(), '1::bigint', 'x.id::bigint') || ') t) AS c FROM (VALUES(1),(2),(3),(4)) x(id) ORDER BY x.id',
  '[{"id":1,"c":3},{"id":2,"c":2},{"id":3,"c":1},{"id":4,"c":0}]'::jsonb, 'no_set');
SELECT verify_agg('subquery',       'SELECT (' || count_q(inner_q()) || ') AS c',                    cnt_exp(3),  'no_set');
SELECT verify_agg('cte',            'WITH z AS MATERIALIZED (' || inner_q() || ') SELECT count(*) AS c FROM z', cnt_exp(3), 'no_set');
SELECT verify_agg('cte_inline',     'WITH z AS NOT MATERIALIZED (' || inner_q() || ') SELECT count(*) AS c FROM z', cnt_exp(3), 'no_set');
SELECT verify_agg('cte_again',      'WITH z AS MATERIALIZED (' || inner_q() || ') SELECT count(*) AS c FROM z x, z y', cnt_exp(9), 'no_set');
SELECT verify_agg('ordinary',       count_q('SELECT DISTINCT src FROM e OFFSET 0'),                  cnt_exp(3),  'ordinary');
SELECT verify_agg('ordinary_multi', count_q('SELECT DISTINCT e.dst FROM e INNER JOIN v ON e.src=v.id'), cnt_exp(3), 'ordinary');
SELECT verify_agg('ordinary_cte',   'WITH z AS (SELECT DISTINCT dst FROM e) SELECT count(*) AS c FROM (SELECT DISTINCT dst FROM z) t', cnt_exp(3), 'ordinary');
SELECT verify_agg('multi_anchor',   replace(count_q(inner_q()), 'v0.id=1', 'v0.id<=2'),              cnt_exp(3),  'no_direct');
SELECT verify_agg('count_arg',      replace(count_q(inner_q()), 'count(*)', 'count(endpoint)'),      cnt_exp(3),  'no_set');

-- ============================================================================
-- Part 2: 22 prepared plan_cache_mode checks (force_generic_plan & force_custom_plan)
-- ============================================================================
DO $$
DECLARE
  v_mode text;
  v_base text := count_q(inner_q());
BEGIN
  FOREACH v_mode IN ARRAY ARRAY['force_generic_plan', 'force_custom_plan'] LOOP
    PERFORM set_config('plan_cache_mode', v_mode, false);

    EXECUTE 'PREPARE pc(bigint) AS ' || replace(v_base, '1::bigint', '$1');
    PERFORM verify_agg(v_mode || '1',    'EXECUTE pc(1)',    cnt_exp(3), CASE WHEN v_mode = 'force_generic_plan' THEN 'no_direct' ELSE 'either' END);
    PERFORM verify_agg(v_mode || '2',    'EXECUTE pc(2)',    cnt_exp(2), CASE WHEN v_mode = 'force_generic_plan' THEN 'no_direct' ELSE 'either' END);
    PERFORM verify_agg(v_mode || '3',    'EXECUTE pc(3)',    cnt_exp(1), CASE WHEN v_mode = 'force_generic_plan' THEN 'no_direct' ELSE 'either' END);
    PERFORM verify_agg(v_mode || '4',    'EXECUTE pc(4)',    cnt_exp(0), CASE WHEN v_mode = 'force_generic_plan' THEN 'no_direct' ELSE 'either' END);
    PERFORM verify_agg(v_mode || 'NULL', 'EXECUTE pc(NULL)', cnt_exp(0), CASE WHEN v_mode = 'force_generic_plan' THEN 'no_direct' ELSE 'either' END);
    DEALLOCATE pc;

    EXECUTE 'PREPARE po(bigint) AS ' || count_q(inner_q() || ' OFFSET $1');
    PERFORM verify_agg(v_mode || 'off0',    'EXECUTE po(0)',    cnt_exp(3), CASE WHEN v_mode = 'force_generic_plan' THEN 'no_set' ELSE 'either' END);
    PERFORM verify_agg(v_mode || 'off1',    'EXECUTE po(1)',    cnt_exp(2), 'no_set');
    PERFORM verify_agg(v_mode || 'off2',    'EXECUTE po(2)',    cnt_exp(1), 'no_set');
    PERFORM verify_agg(v_mode || 'off3',    'EXECUTE po(3)',    cnt_exp(0), 'no_set');
    PERFORM verify_agg(v_mode || 'offNULL', 'EXECUTE po(NULL)', cnt_exp(3), CASE WHEN v_mode = 'force_generic_plan' THEN 'no_set' ELSE 'either' END);
    PERFORM expect_error_agg(v_mode || 'negative', 'EXECUTE po(-1)', '2201X');
    DEALLOCATE po;
  END LOOP;
END $$;
RESET plan_cache_mode;

-- ============================================================================
-- Part 3: 6 MVCC / REPEATABLE READ snapshot checks (autonomous txn commits)
-- ============================================================================
DO $$
BEGIN
  EXECUTE 'PREPARE stable AS ' || count_q(inner_q());
END $$;

BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT verify_agg('rr_pre', 'EXECUTE stable', cnt_exp(3), 'direct');
SELECT auto_exec('INSERT INTO agg56.e VALUES (7, 3, 4)');
SELECT verify_agg('rr_committed', 'EXECUTE stable', cnt_exp(3), 'direct');
COMMIT;

SELECT verify_agg('rr_next', 'EXECUTE stable', cnt_exp(4), 'direct');

-- Single-session RR snapshot before/after autonomous DELETE commit:
-- In RR transaction, autonomous DELETE commits concurrently yet old snapshot still sees 4;
-- after COMMIT, next snapshot sees 1. (Uncommitted concurrent writer state is also covered by Python multi-session driver.)
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT verify_agg('before_commit', 'EXECUTE stable', cnt_exp(4), 'direct');
SELECT auto_exec('DELETE FROM agg56.v WHERE id = 2');
SELECT verify_agg('before_commit_rr_hold', 'EXECUTE stable', cnt_exp(4), 'direct');
COMMIT;
SELECT verify_agg('after_commit', 'EXECUTE stable', cnt_exp(1), 'direct');

SELECT auto_exec('INSERT INTO agg56.v VALUES (2); DELETE FROM agg56.e WHERE id = 7');
SELECT verify_agg('restored', 'EXECUTE stable', cnt_exp(3), 'direct');

-- ============================================================================
-- Part 4: Index drop & rebuild (UBTree RCR + UBTree PCR)
-- ============================================================================
DROP INDEX ix;
SELECT verify_agg('dropped_index', 'EXECUTE stable', cnt_exp(3), 'ordinary');
CREATE INDEX ix ON e USING ubtree (src) INCLUDE (dst, id) WITH (index_type = rcr);
SELECT verify_agg('rebuilt_index', 'EXECUTE stable', cnt_exp(3), 'direct');

DROP INDEX ix;
CREATE INDEX ix ON e USING ubtree (src) INCLUDE (dst, id) WITH (index_type = pcr);
SELECT verify_agg('rebuilt_index_pcr', 'EXECUTE stable', cnt_exp(3), 'direct');

-- ============================================================================
-- Part 5: 7 privilege, Row Level Security (RLS), and REVOKE checks
-- ============================================================================
GRANT USAGE ON SCHEMA agg56 TO graph_agg56_r;
GRANT EXECUTE ON FUNCTION agg56.verify_agg(text, text, jsonb, text) TO graph_agg56_r;
GRANT EXECUTE ON FUNCTION agg56.expect_error_agg(text, text, text) TO graph_agg56_r;
GRANT EXECUTE ON FUNCTION agg56.exec_json_rows(text) TO graph_agg56_r;
GRANT EXECUTE ON FUNCTION agg56.log_agg(text, text, int, boolean, boolean, text, text) TO graph_agg56_r;
GRANT EXECUTE ON FUNCTION agg56.inner_q() TO graph_agg56_r;
GRANT EXECUTE ON FUNCTION agg56.count_q(text) TO graph_agg56_r;
GRANT EXECUTE ON FUNCTION agg56.cnt_exp(bigint) TO graph_agg56_r;
GRANT SELECT ON g, v, e TO graph_agg56_r;

SET ROLE graph_agg56_r PASSWORD 'GraphTest@2026';
SELECT verify_agg('permitted', 'EXECUTE stable', cnt_exp(3), 'direct');
RESET ROLE;

ALTER TABLE v ENABLE ROW LEVEL SECURITY;
CREATE ROW LEVEL SECURITY POLICY pv ON v USING (id <= 2);
ALTER TABLE e ENABLE ROW LEVEL SECURITY;
CREATE ROW LEVEL SECURITY POLICY pe ON e USING (src <= 2);

SET ROLE graph_agg56_r PASSWORD 'GraphTest@2026';
SELECT verify_agg('restricted', 'EXECUTE stable', cnt_exp(2), 'ordinary');
SELECT verify_agg('restricted_new', count_q(inner_q() || ' OFFSET 0'), cnt_exp(2), 'ordinary');
RESET ROLE;

ALTER ROW LEVEL SECURITY POLICY pe ON e USING (dst = 1);

SET ROLE graph_agg56_r PASSWORD 'GraphTest@2026';
SELECT verify_agg('policy_changed', 'EXECUTE stable', cnt_exp(1), 'ordinary');
RESET ROLE;

ALTER TABLE e DISABLE ROW LEVEL SECURITY;
ALTER TABLE v DISABLE ROW LEVEL SECURITY;

SET ROLE graph_agg56_r PASSWORD 'GraphTest@2026';
SELECT verify_agg('unrestricted', 'EXECUTE stable', cnt_exp(3), 'direct');
RESET ROLE;

REVOKE SELECT ON e FROM graph_agg56_r;
SET ROLE graph_agg56_r PASSWORD 'GraphTest@2026';
SELECT expect_error_agg('revoked_table', 'EXECUTE stable', '42501');
RESET ROLE;

GRANT SELECT ON e TO graph_agg56_r;
REVOKE SELECT ON g FROM graph_agg56_r;
SET ROLE graph_agg56_r PASSWORD 'GraphTest@2026';
SELECT expect_error_agg('revoked_graph', 'EXECUTE stable', '42501');
RESET ROLE;

DEALLOCATE ALL;

-- Deterministic summary & hard count assertion (56 boundary checks + before_commit_rr_hold + rebuilt_index_pcr = 58)
DO $$
DECLARE
  v_total int;
BEGIN
  SELECT count(*) INTO v_total FROM agg56.agg_log;
  IF v_total <> 58 THEN
    RAISE EXCEPTION 'agg56 total check count mismatch: got % expected 58', v_total;
  END IF;
END $$;

SELECT count(*) AS total_checks,
       count(*) FILTER (WHERE kind = 'verify') AS verify_checks,
       count(*) FILTER (WHERE kind = 'error') AS error_checks
FROM agg56.agg_log;

SELECT seq, name, kind, fixed_cnt, endpoint_sets, direct, expect_mode, errcode
FROM agg56.agg_log
ORDER BY seq;

-- Clean up cluster-wide role before dropping DB
DROP SCHEMA agg56 CASCADE;
DROP ROLE graph_agg56_r;

\c regression
DROP DATABASE graph_ustore_agg56_db;
