\set ECHO none
CREATE DATABASE graph_stats_access_db DBCOMPATIBILITY 'PG';
\c graph_stats_access_db
SET enable_default_ustore_table = on;
CREATE EXTENSION test_graph_core;

\set ON_ERROR_STOP 1
SET client_min_messages=warning;
DROP ROLE IF EXISTS ggc_stats_reader, ggc_stats_maintainer, ggc_stats_owner, ggc_stats_v_maint, ggc_stats_e_maint;
CREATE ROLE ggc_stats_owner PASSWORD 'GraphTest@2026';
CREATE ROLE ggc_stats_maintainer PASSWORD 'GraphTest@2026';
CREATE ROLE ggc_stats_reader PASSWORD 'GraphTest@2026';
-- openGauss checks table ownership (pg_class_ownercheck) instead of PG19 MAINTAIN.
-- Dedicated owner-group roles with revoked default SELECT ACL decouple maintenance
-- authority from full-table SELECT privilege so every PG19 access case is preserved.
CREATE ROLE ggc_stats_v_maint PASSWORD 'GraphTest@2026';
CREATE ROLE ggc_stats_e_maint PASSWORD 'GraphTest@2026';
GRANT ggc_stats_v_maint, ggc_stats_e_maint TO ggc_stats_owner;
CREATE SCHEMA ggc_stats_access AUTHORIZATION ggc_stats_owner;
GRANT USAGE ON SCHEMA ggc_stats_access TO ggc_stats_maintainer,ggc_stats_reader;
SET search_path=ggc_stats_access,public;

CREATE FUNCTION ggc_stats_access.stats_assert(ok boolean, message text) RETURNS void
LANGUAGE plpgsql AS $$BEGIN
 IF ok IS DISTINCT FROM true THEN RAISE EXCEPTION 'graph stats: %',message; END IF;
END$$;
CREATE FUNCTION ggc_stats_access.stats_denied(command text, expected text DEFAULT '42501')
RETURNS void LANGUAGE plpgsql AS $$BEGIN
 BEGIN
  EXECUTE command;
 EXCEPTION WHEN OTHERS THEN
  IF SQLSTATE=expected THEN RETURN; END IF;
  RAISE;
 END;
 RAISE EXCEPTION 'command unexpectedly succeeded: %',command;
END$$;
CREATE FUNCTION ggc_stats_access.stats_counter_matches(bytea,jsonb,integer) RETURNS boolean
AS '$libdir/test_graph_core','test_graph_counter_matches' LANGUAGE C STRICT NOT FENCED;

SET ROLE ggc_stats_owner PASSWORD 'GraphTest@2026';
CREATE TABLE v(id bigint PRIMARY KEY);
CREATE TABLE e(id bigint PRIMARY KEY,src bigint NOT NULL,dst bigint NOT NULL,weight bigint);
INSERT INTO v SELECT generate_series(1,4);
INSERT INTO e VALUES(1,1,2,1),(2,1,2,1),(3,2,3,1),(4,3,4,1);
CREATE INDEX e_out ON e(src);
CREATE PROPERTY GRAPH g VERTEX TABLES(v KEY(id))
 EDGE TABLES(e KEY(id) SOURCE KEY(src) REFERENCES v(id)
                     DESTINATION KEY(dst) REFERENCES v(id));
ANALYZE v;
ANALYZE e;
CREATE TABLE config AS
SELECT 'g'::regclass::oid AS graph_oid,p.oid AS edge_oid,'e_out'::regclass::oid AS index_oid,
 json_build_object('seed',7,'seed_target',4,'hops',2,
  'predicate_attnum',4,'predicate_min',0,'predicate_max',10,'predicate_clause_id',1,
  'max_scan_pages',100,'max_examined_entries',10000,'max_bindings',1000,
  'max_bindings_per_seed',1000,'max_entries_per_seed',1000,
  'max_memory_bytes',67108864,'max_payload_bytes',1048576,'max_profiles',64,
  'max_parent_batch',4,'deadline_ms',10000,'lock_timeout_ms',1000)::jsonb AS opts,
 json_build_object('mode','full','seed',7,'vertex_sample_target',4,'strata',1,
  'heavy_hitter_limit',1,'max_scan_pages',100,'max_examined_entries',10000,
  'max_bindings',1000,'max_entries_per_seed',1000,'max_memory_bytes',67108864,
  'max_payload_bytes',1048576,'max_profiles',64,'deadline_ms',10000,
  'lock_timeout_ms',1000,'throttle_delay_ms',0)::jsonb AS single_options
FROM pg_propgraph_element p WHERE p.pgepgid='g'::regclass AND p.pgekind='e';
CREATE TABLE scopes(role_name name PRIMARY KEY,l jsonb,p jsonb,lo oid,po oid);
GRANT SELECT ON g,v,e,config,scopes TO ggc_stats_maintainer,ggc_stats_reader;
GRANT INSERT,UPDATE,DELETE ON scopes TO ggc_stats_maintainer;
RESET ROLE;

ALTER TABLE v OWNER TO ggc_stats_v_maint;
ALTER TABLE e OWNER TO ggc_stats_e_maint;
REVOKE ALL ON v FROM ggc_stats_v_maint;
REVOKE ALL ON e FROM ggc_stats_e_maint;
GRANT ALL ON v,e TO ggc_stats_owner;
GRANT SELECT ON v,e TO ggc_stats_maintainer,ggc_stats_reader;
GRANT ggc_stats_v_maint,ggc_stats_e_maint TO ggc_stats_maintainer;

CREATE FUNCTION ggc_stats_access.stats_scope(physical boolean DEFAULT false) RETURNS jsonb
LANGUAGE sql AS $$
 SELECT json_build_object('catalog_provider_oid',0,'graph_oid',graph_oid::bigint,
  'edge_element_oid',edge_oid::bigint,'index_relid',CASE WHEN physical THEN index_oid::bigint ELSE 0 END,
  'effective_role',(SELECT oid::bigint FROM pg_roles WHERE rolname=current_user),
  'endpoint_domain',77,'scope_kind',CASE WHEN physical THEN 2 ELSE 1 END,
  'direction',1,'path_mode',1,'result_mode',1,'catalog_generation',7,
  'security_generation',11,'build_generation',CASE WHEN physical THEN 1 ELSE 0 END,
  'semantic_fingerprint',66001)::jsonb FROM ggc_stats_access.config
$$;
CREATE FUNCTION ggc_stats_access.stats_estimate() RETURNS jsonb LANGUAGE sql AS $$
 SELECT public.test_graph_path_cost(graph_oid,edge_oid,index_oid,77,1,7,11,1,66001,
  2,1,1.0,ARRAY[0,0]::float8[],64,1048576)::jsonb FROM ggc_stats_access.config
$$;
CREATE FUNCTION ggc_stats_access.stats_collect() RETURNS jsonb LANGUAGE sql AS $$
 SELECT pg_graph_statistic_collect_path(lo,po,opts)
 FROM ggc_stats_access.scopes,ggc_stats_access.config WHERE role_name=current_user
$$;
CREATE FUNCTION ggc_stats_access.stats_ready() RETURNS boolean LANGUAGE sql AS $$
 SELECT j->>'logical_state'='1' AND j->>'physical_state'='1'
  AND NOT (j->'stages'->0->>'logical_fallback')::boolean
  AND NOT (j->'stages'->0->>'physical_fallback')::boolean
 FROM (SELECT ggc_stats_access.stats_estimate() AS j) s
$$;

-- Ordinary table/graph owner: both collectors and physical index scope work.
SET ROLE ggc_stats_owner PASSWORD 'GraphTest@2026';
INSERT INTO scopes SELECT current_user,l,p,
 pg_graph_statistic_create(l,'{}'),pg_graph_statistic_create(p,'{}')
FROM (SELECT ggc_stats_access.stats_scope() AS l,ggc_stats_access.stats_scope(true) AS p) s;
SELECT ggc_stats_access.stats_assert(
 (pg_graph_statistic_collect(lo,single_options)->>'status')='READY','owner single-hop')
FROM scopes,config WHERE role_name=current_user;
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_collect()->>'status'='READY','owner path');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_ready(),'owner consumes its own profiles');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_estimate()->>'uncertainty_unknown'='true',
 'unchanged counters do not invent a statistical confidence interval');
SELECT ggc_stats_access.stats_denied('SELECT pg_graph_statistic_publish(lo,''[]'') FROM ggc_stats_access.scopes WHERE role_name=current_user');
SELECT ggc_stats_access.stats_denied('SELECT pg_graph_statistic_read(lo,l) FROM ggc_stats_access.scopes WHERE role_name=current_user');
SELECT ggc_stats_access.stats_denied('SELECT * FROM pg_graph_statistic_data');
RESET ROLE;

-- Arbitrarily old observation timestamps are not evidence of data changes.
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_counter_matches(h.gstscope,
 jsonb_set(d.gstdmetadata->'change_baseline'->'counters','{sampled_at_us}','0'),0),
 'freshness has no wall-clock TTL')
FROM pg_graph_statistic h JOIN pg_graph_statistic_data d ON d.gstdstatid=h.oid
WHERE h.oid=(SELECT lo FROM scopes WHERE role_name='ggc_stats_owner') LIMIT 1;

-- Maintenance ownership + complete SELECT is sufficient, while role scope stays exact.
SET ROLE ggc_stats_maintainer PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_estimate()->>'logical_state'='0',
 'another role never consumes the owner profile');
SELECT ggc_stats_access.stats_denied('SELECT pg_graph_statistic_create(l,''{}'') FROM ggc_stats_access.scopes WHERE role_name=''ggc_stats_owner''');
SELECT ggc_stats_access.stats_denied('SELECT pg_graph_statistic_collect_path(lo,po,opts) FROM ggc_stats_access.scopes,ggc_stats_access.config WHERE role_name=''ggc_stats_owner''');
SELECT ggc_stats_access.stats_denied('SELECT pg_graph_statistic_drop(lo) FROM ggc_stats_access.scopes WHERE role_name=''ggc_stats_owner''');
INSERT INTO scopes SELECT current_user,l,p,
 pg_graph_statistic_create(l,'{}'),pg_graph_statistic_create(p,'{}')
FROM (SELECT ggc_stats_access.stats_scope() AS l,ggc_stats_access.stats_scope(true) AS p) s;
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_collect()->>'status'='READY','maintainer path');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_ready(),'maintainer consumes its own profiles');
RESET ROLE;

SET ROLE ggc_stats_reader PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_denied('SELECT pg_graph_statistic_create(ggc_stats_access.stats_scope(),''{}'')');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_estimate()->>'logical_state'='0','reader has no profile');
RESET ROLE;
REVOKE SELECT ON e FROM ggc_stats_reader;
GRANT SELECT(id,src,dst) ON e TO ggc_stats_reader;
GRANT ggc_stats_e_maint,ggc_stats_v_maint TO ggc_stats_reader;
SET ROLE ggc_stats_reader PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_denied('SELECT pg_graph_statistic_create(ggc_stats_access.stats_scope(),''{}'')');
RESET ROLE;
REVOKE ggc_stats_e_maint,ggc_stats_v_maint FROM ggc_stats_reader;

-- Revoking maintenance stops collection but not safe SELECT-only consumption.
REVOKE ggc_stats_e_maint FROM ggc_stats_maintainer;
SET ROLE ggc_stats_maintainer PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_denied('SELECT ggc_stats_access.stats_collect()');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_ready(),'SELECT-only consumption remains safe');
RESET ROLE;
GRANT ggc_stats_e_maint TO ggc_stats_maintainer;
REVOKE SELECT ON e FROM ggc_stats_maintainer;
SET ROLE ggc_stats_maintainer PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_denied('SELECT ggc_stats_access.stats_collect()');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_estimate()->>'logical_state'='3',
 'revoked complete visibility falls back');
RESET ROLE;
GRANT SELECT ON e TO ggc_stats_maintainer;
REVOKE SELECT ON g FROM ggc_stats_maintainer;
SET ROLE ggc_stats_maintainer PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_denied('SELECT ggc_stats_access.stats_collect()');
RESET ROLE;
GRANT SELECT ON g TO ggc_stats_maintainer;

-- Even an owner/BYPASSRLS population is not used for an RLS relation.
ALTER TABLE e ENABLE ROW LEVEL SECURITY;
SET ROLE ggc_stats_owner PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_denied('SELECT ggc_stats_access.stats_collect()');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_estimate()->>'logical_state'='3','RLS fallback');
RESET ROLE;
ALTER TABLE e DISABLE ROW LEVEL SECURITY;

-- Local unflushed DML must be observed immediately in the same transaction.
SET ROLE ggc_stats_owner PASSWORD 'GraphTest@2026';
BEGIN;
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_collect()->>'status'='READY','pre-DML recollect');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_ready(),'collection reads do not stale counters');
INSERT INTO e VALUES(5,1,3,1),(6,1,4,1);
SELECT ggc_stats_access.stats_assert(j->>'logical_state'='3' AND j->>'physical_state'='3'
 AND (j->'stages'->0->>'logical_fallback')::boolean
 AND (j->'stages'->0->>'physical_fallback')::boolean,'DML changes cause actual fallback')
FROM (SELECT ggc_stats_access.stats_estimate() AS j) s;
ROLLBACK;
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_collect()->>'status'='READY','refresh after rollback');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_ready(),'refresh restores usable profiles');
ANALYZE e;
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_estimate()->>'logical_state'='3','ANALYZE baseline change');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_collect()->>'status'='READY','refresh after analyze');
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_ready(),'ANALYZE then recollect is usable');
RESET ROLE;

-- Unknown counters must actually fall back; returning stale values is wrong.
SET track_counts=off;
SET ROLE ggc_stats_owner PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_assert(j->>'logical_state'='2' AND j->>'physical_state'='2'
 AND (j->'stages'->0->>'logical_fallback')::boolean,'unavailable counters are PARTIAL')
FROM (SELECT ggc_stats_access.stats_estimate() AS j) s;
RESET ROLE;
SET track_counts=on;
SELECT pg_stat_reset_single_table_counters('e'::regclass);
SET ROLE ggc_stats_owner PASSWORD 'GraphTest@2026';
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_estimate()->>'logical_state'='3','counter reset invalidates');
ALTER TABLE e ADD COLUMN description text;
SELECT ggc_stats_access.stats_assert(ggc_stats_access.stats_estimate()->>'logical_state'='3','DDL dependency invalidates');
RESET ROLE;

-- Dropping one's own scope remains possible after all base grants are lost.
REVOKE SELECT ON e,v FROM ggc_stats_maintainer;
REVOKE ggc_stats_e_maint,ggc_stats_v_maint FROM ggc_stats_maintainer;
SET ROLE ggc_stats_maintainer PASSWORD 'GraphTest@2026';
SELECT pg_graph_statistic_drop(lo),pg_graph_statistic_drop(po)
FROM scopes WHERE role_name=current_user;
RESET ROLE;
DROP SCHEMA ggc_stats_access CASCADE;
DROP ROLE ggc_stats_reader;
DROP ROLE ggc_stats_maintainer;
DROP ROLE ggc_stats_owner;
DROP ROLE ggc_stats_v_maint;
DROP ROLE ggc_stats_e_maint;
RESET search_path;
SELECT 'graph_stats_access_ok';

\c regression
DROP DATABASE graph_stats_access_db;
