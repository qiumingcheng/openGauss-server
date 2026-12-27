\set ECHO none
CREATE DATABASE graph_stats_membership_db DBCOMPATIBILITY 'PG';
\c graph_stats_membership_db
SET enable_default_ustore_table = on;
CREATE EXTENSION test_graph_core;

\set ON_ERROR_STOP 1
SET client_min_messages=warning;
SET enable_codegen=off;
SET plan_cache_mode=force_generic_plan;
DROP ROLE IF EXISTS ggc_stats_member, ggc_stats_full;
CREATE ROLE ggc_stats_full PASSWORD 'GraphTest@2026';
CREATE ROLE ggc_stats_member PASSWORD 'GraphTest@2026';
GRANT ggc_stats_full TO ggc_stats_member;
CREATE SCHEMA ggc_stats_membership;
SET search_path=ggc_stats_membership,public;
GRANT USAGE ON SCHEMA ggc_stats_membership TO ggc_stats_member, ggc_stats_full;
CREATE TABLE v(id bigint PRIMARY KEY,secret text);
CREATE TABLE e(id bigint PRIMARY KEY,src bigint NOT NULL,dst bigint NOT NULL,secret text);
INSERT INTO v SELECT i,'hidden' FROM generate_series(1,5) i;
INSERT INTO e SELECT (s-1)*4+j,s,s+1,'hidden'
 FROM generate_series(1,4) s,generate_series(1,4) j;
CREATE INDEX e_out ON e(src);
CREATE PROPERTY GRAPH g VERTEX TABLES(v KEY(id) PROPERTIES(id))
 EDGE TABLES(e KEY(id) SOURCE KEY(src) REFERENCES v(id)
 DESTINATION KEY(dst) REFERENCES v(id) PROPERTIES(id,src,dst));
ANALYZE v;
ANALYZE e;
-- openGauss uses ownership (pg_class_ownercheck) for maintenance authorization;
-- owning v and e via ggc_stats_full gives full SELECT + maintenance via membership.
ALTER TABLE v OWNER TO ggc_stats_full;
ALTER TABLE e OWNER TO ggc_stats_full;
GRANT SELECT ON v,e TO ggc_stats_full;
GRANT SELECT ON g TO ggc_stats_member;
-- These grants remain after membership is revoked. Query execution is still
-- authorized, but the role no longer has the full visibility required to use
-- global statistics. The unreferenced secret columns are never granted here.
GRANT SELECT(id) ON v TO ggc_stats_member;
GRANT SELECT(id,src,dst) ON e TO ggc_stats_member;
CREATE TABLE config(q text,l jsonb,p jsonb,opts jsonb,lo oid,po oid,
 ordinary_mark bigint,native_mark bigint);
INSERT INTO config(q,opts) VALUES(
 $query$SELECT DISTINCT endpoint FROM GRAPH_TABLE(g MATCH (a IS v WHERE a.id=1::bigint)
 -[x1 IS e]->(b IS v)-[x2 IS e]->(c IS v)-[x3 IS e]->(d IS v)-[x4 IS e]->(z IS v)
 COLUMNS(z.id AS endpoint)) gt$query$,
 '{"seed":1,"seed_target":1,"hops":4,"predicate_attnum":0,"predicate_min":0,
 "predicate_max":0,"predicate_clause_id":0,"max_scan_pages":1000,"max_examined_entries":10000,
 "max_bindings":16,"max_bindings_per_seed":4,"max_entries_per_seed":64,
 "max_memory_bytes":1048576,"max_payload_bytes":1048576,"max_profiles":64,
 "max_parent_batch":8,"deadline_ms":10000,"lock_timeout_ms":1000}');
UPDATE config SET l=test_graph_pgq_statistics_scope(q)::jsonb||json_build_object(
 'effective_role',(SELECT oid::bigint FROM pg_roles WHERE rolname='ggc_stats_member'))::jsonb;
UPDATE config SET p=l||json_build_object('scope_kind',2,
 'index_relid','e_out'::regclass::oid::bigint,'build_generation',1)::jsonb;
CREATE TABLE observations(phase text,statistics text,ordinary_mark bigint,native_mark bigint);
CREATE SEQUENCE ordinary_plan_count;
CREATE SEQUENCE native_plan_count;
GRANT SELECT,UPDATE ON config TO ggc_stats_member;
GRANT SELECT,INSERT ON observations TO ggc_stats_member;
GRANT USAGE,SELECT ON ordinary_plan_count,native_plan_count TO ggc_stats_member;

CREATE FUNCTION ggc_stats_membership.membership_assert(ok boolean,message text) RETURNS void
LANGUAGE plpgsql AS $$BEGIN
 IF ok IS DISTINCT FROM true THEN RAISE EXCEPTION 'stats membership: %',message; END IF;
END$$;
CREATE FUNCTION ggc_stats_membership.membership_plan(statement text) RETURNS jsonb
LANGUAGE plpgsql AS $$DECLARE p jsonb; BEGIN
 EXECUTE 'EXPLAIN(FORMAT JSON) '||statement INTO p; RETURN p;
END$$;
CREATE FUNCTION ggc_stats_membership.membership_find_fixed(doc jsonb) RETURNS jsonb
LANGUAGE sql AS $$
 WITH RECURSIVE plans(n) AS (
  SELECT doc->0->'Plan'
  UNION ALL
  SELECT c FROM plans CROSS JOIN LATERAL jsonb_array_elements(n->'Plans') c
 )
 SELECT n FROM plans
 WHERE n->>'Node Type'='Graph Expand' AND (n ? 'Graph Stage Model')
 LIMIT 1
$$;
CREATE FUNCTION ggc_stats_membership.membership_graph(statement text DEFAULT 'EXECUTE membership_graph')
RETURNS jsonb LANGUAGE sql AS $$
 SELECT ggc_stats_membership.membership_find_fixed(
  ggc_stats_membership.membership_plan(statement))
$$;
-- Test-only instruments. The deliberately false IMMUTABLE declaration makes
-- each nextval run at planning time, so a changed value detects replanning.
CREATE FUNCTION ggc_stats_membership.membership_ordinary_tick() RETURNS bigint
LANGUAGE plpgsql IMMUTABLE AS $$BEGIN
 RETURN nextval('ggc_stats_membership.ordinary_plan_count'); END$$;
CREATE FUNCTION ggc_stats_membership.membership_native_tick() RETURNS bigint
LANGUAGE plpgsql IMMUTABLE AS $$BEGIN
 RETURN nextval('ggc_stats_membership.native_plan_count'); END$$;
CREATE FUNCTION ggc_stats_membership.membership_check(phase text,ready boolean) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE n jsonb; fresh jsonb; ordinary bigint; native_row record;
 old_ordinary bigint; old_native bigint; endpoint bigint; statement text; expected text;
BEGIN
 expected:=CASE WHEN ready THEN 'READY' ELSE 'STALE' END;
 n:=ggc_stats_membership.membership_graph();
 PERFORM ggc_stats_membership.membership_assert(n->>'Graph Statistics' LIKE
  'logical='||expected||'%physical='||expected||'%',phase||': cached graph state');
 SELECT q,ordinary_mark,native_mark INTO statement,old_ordinary,old_native
 FROM ggc_stats_membership.config;
 fresh:=ggc_stats_membership.membership_graph('/*+ GraphRoute(btree) */ '||statement);
 PERFORM ggc_stats_membership.membership_assert(fresh->>'Graph Statistics' LIKE
  'logical='||expected||'%physical='||expected||'%',phase||': fresh graph state');
 EXECUTE 'EXECUTE membership_graph' INTO STRICT endpoint;
 PERFORM ggc_stats_membership.membership_assert(endpoint=5,phase||': graph results');
 EXECUTE 'EXECUTE membership_ordinary' INTO STRICT ordinary;
 EXECUTE 'EXECUTE membership_native' INTO STRICT native_row;
 PERFORM ggc_stats_membership.membership_assert(native_row.endpoint=5,phase||': native results');
 PERFORM ggc_stats_membership.membership_assert(old_ordinary IS NULL OR ordinary=old_ordinary,
  phase||': ordinary PREPARE must not be invalidated');
 PERFORM ggc_stats_membership.membership_assert(old_native IS NULL OR native_row.marker>old_native,
  phase||': logical-only native statistics plan must be invalidated');
 PERFORM ggc_stats_membership.membership_assert(
  ggc_stats_membership.membership_find_fixed(
   ggc_stats_membership.membership_plan('EXECUTE membership_native')) IS NULL,
  phase||': native route');
 PERFORM ggc_stats_membership.membership_assert(has_table_privilege('ggc_stats_membership.e','SELECT')=ready AND
  has_column_privilege('ggc_stats_membership.e','id','SELECT') AND
  has_column_privilege('ggc_stats_membership.e','secret','SELECT')=ready,phase||': effective ACLs');
 IF NOT ready THEN
  BEGIN
   PERFORM pg_graph_statistic_collect_path(lo,po,opts) FROM ggc_stats_membership.config;
   RAISE EXCEPTION 'collection after privilege revocation unexpectedly succeeded';
  EXCEPTION WHEN insufficient_privilege THEN NULL;
  END;
 END IF;
 UPDATE ggc_stats_membership.config SET ordinary_mark=ordinary,native_mark=native_row.marker;
 INSERT INTO ggc_stats_membership.observations VALUES(phase,n->>'Graph Statistics',ordinary,native_row.marker);
END$$;

SET ROLE ggc_stats_member PASSWORD 'GraphTest@2026';
DO $$
DECLARE logical_oid oid; physical_oid oid; statement text;
BEGIN
 SELECT pg_graph_statistic_create(l,'{"anchor_condition":{"version":1,"key":1}}'),
  pg_graph_statistic_create(p,'{"anchor_condition":{"version":1,"key":1}}')
 INTO logical_oid,physical_oid FROM ggc_stats_membership.config;
 UPDATE ggc_stats_membership.config SET lo=logical_oid,po=physical_oid;
 PERFORM ggc_stats_membership.membership_assert(
  (SELECT pg_graph_statistic_collect_path(lo,po,opts)->>'status'='READY'
   FROM ggc_stats_membership.config),
  'initial own-role collection via inherited privileges');
 SELECT q INTO statement FROM ggc_stats_membership.config;
 EXECUTE 'PREPARE membership_graph AS /*+ GraphRoute(btree) */ '||statement;
 EXECUTE 'PREPARE membership_ordinary AS SELECT ggc_stats_membership.membership_ordinary_tick()';
 -- The subquery uses the native logical-only graph estimator. Its outer
 -- constant projection detects replanning without changing graph semantics.
 EXECUTE 'PREPARE membership_native AS /*+ GraphRoute(relational) */ SELECT r.endpoint,'||
  'ggc_stats_membership.membership_native_tick() AS marker FROM ('||statement||') r';
END$$;
SELECT ggc_stats_membership.membership_check('initial',true);
RESET ROLE;
REVOKE ggc_stats_full FROM ggc_stats_member;
SET ROLE ggc_stats_member PASSWORD 'GraphTest@2026';
SELECT ggc_stats_membership.membership_check('membership_revoked',false);
RESET ROLE;
GRANT ggc_stats_full TO ggc_stats_member;
SET ROLE ggc_stats_member PASSWORD 'GraphTest@2026';
SELECT ggc_stats_membership.membership_check('membership_restored',true);
RESET ROLE;
-- openGauss uses role-level NOINHERIT/INHERIT (no per-grant WITH INHERIT option).
-- Toggling NOINHERIT immediately revokes inherited full visibility and invalidates
-- cached plans via AUTHOID; restoring INHERIT restores READY state.
ALTER ROLE ggc_stats_member NOINHERIT;
SET ROLE ggc_stats_member PASSWORD 'GraphTest@2026';
SELECT ggc_stats_membership.membership_check('role_noinherit',false);
RESET ROLE;
ALTER ROLE ggc_stats_member INHERIT;
SET ROLE ggc_stats_member PASSWORD 'GraphTest@2026';
SELECT ggc_stats_membership.membership_check('role_inherit',true);
SELECT ggc_stats_membership.membership_assert(
 EXISTS (SELECT 1 FROM pg_prepared_statements WHERE name='membership_graph'),
 'prepared graph plan exists');
SELECT ggc_stats_membership.membership_assert(
 EXISTS (SELECT 1 FROM pg_prepared_statements WHERE name='membership_native'),
 'prepared native plan exists');
SELECT ggc_stats_membership.membership_assert(
 (SELECT last_value FROM ordinary_plan_count)=
 (SELECT ordinary_mark FROM config),'ordinary plan folded only once');
SELECT * FROM observations ORDER BY ctid;
DEALLOCATE membership_graph;
DEALLOCATE membership_native;
DEALLOCATE membership_ordinary;
RESET ROLE;
DROP SCHEMA ggc_stats_membership CASCADE;
DROP ROLE ggc_stats_member;
DROP ROLE ggc_stats_full;
RESET search_path;
RESET plan_cache_mode;
RESET enable_codegen;
SELECT 'graph_stats_membership_ok';

\c regression
DROP DATABASE graph_stats_membership_db;
