\set ECHO none
CREATE DATABASE graph_plan_db DBCOMPATIBILITY 'PG';
\c graph_plan_db
SET enable_default_ustore_table = on;
CREATE EXTENSION test_graph_core;

-- Exercise common graph node and provider ABI contracts.
DO $$
DECLARE nc jsonb; pc jsonb;
BEGIN
 nc := test_graph_node_contract()::jsonb;
 IF NOT ((nc->>'copy_equal')::boolean AND (nc->>'out_read_equal')::boolean
         AND (nc->>'query_jumble_equal')::boolean
         AND (nc->>'mapping_changes_jumble')::boolean
         AND (nc->>'dependency_changes_jumble')::boolean
         AND (nc->>'catalog_generation_ignored_by_jumble')::boolean) THEN
   RAISE EXCEPTION 'graph node contract failed: %', nc;
 END IF;
 pc := test_graph_provider_contract()::jsonb;
 IF NOT ((pc->>'adj_abi_version')::int = 2
         AND (pc->>'scope_match')::boolean
         AND (pc->>'provider_mismatch_rejected')::boolean
         AND (pc->>'build_mismatch_rejected')::boolean
         AND (pc->>'domain_mismatch_rejected')::boolean
         AND (pc->>'budget_bounded')::boolean
         AND (pc->>'zero_budget_rejected')::boolean
         AND (pc->>'abi_size_contract')::boolean
         AND (pc->>'estimate_only')::boolean) THEN
   RAISE EXCEPTION 'graph provider contract failed: %', pc;
 END IF;
END $$;

CREATE FUNCTION pg_temp.graph_plan_metadata() RETURNS boolean
AS '$libdir/test_graph_core', 'test_graph_plan_metadata' LANGUAGE C NOT FENCED;
CREATE FUNCTION pg_temp.graph_custom_parameters() RETURNS boolean
AS '$libdir/test_graph_core', 'test_graph_custom_parameters' LANGUAGE C NOT FENCED;
CREATE FUNCTION pg_temp.graph_native_metadata() RETURNS boolean
AS '$libdir/test_graph_core', 'test_graph_native_metadata' LANGUAGE C NOT FENCED;
DO $$BEGIN
 IF NOT pg_temp.graph_plan_metadata() OR NOT pg_temp.graph_custom_parameters()
    OR NOT pg_temp.graph_native_metadata() THEN
   RAISE EXCEPTION 'graph plan metadata validation failed';
 END IF;
END $$;

-- No concrete provider is required by the C codec tests above.  When the
-- B-tree test fragment is present, also exercise real cached Native Plans.
SET client_min_messages=warning;
DO $$
DECLARE mode text; result bigint; p jsonb; has_native boolean;
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname='test_graph_btree_provider') THEN
   RETURN;
 END IF;
 CREATE SCHEMA ggc_native_plan;
 CREATE TABLE ggc_native_plan.v(id text PRIMARY KEY, name text);
 CREATE TABLE ggc_native_plan.e(id integer PRIMARY KEY, src text, dst text);
 INSERT INTO ggc_native_plan.v VALUES('a','Alice'),('b','Bob'),('c','Carol');
 INSERT INTO ggc_native_plan.e VALUES(1,'a','b'),(2,'a','b'),(3,'b','c');
 CREATE INDEX ON ggc_native_plan.e(src);
 EXECUTE 'CREATE PROPERTY GRAPH ggc_native_plan.g
   VERTEX TABLES(ggc_native_plan.v KEY(id) LABEL v PROPERTIES(id,name))
   EDGE TABLES(ggc_native_plan.e KEY(id)
   SOURCE KEY(src) REFERENCES v(id)
   DESTINATION KEY(dst) REFERENCES v(id)
   LABEL e PROPERTIES(id AS edgeid))';
 EXECUTE $q$PREPARE native_plan_test(text) AS /*+ GraphRoute(btree) */
   SELECT count(*) FROM GRAPH_TABLE(ggc_native_plan.g MATCH
   (a IS v WHERE a.id=$1)-[x IS e]->(b IS v)
   COLUMNS(b.name AS name,x.edgeid AS edgeid)) gt$q$;
 FOREACH mode IN ARRAY ARRAY['force_generic_plan','force_custom_plan'] LOOP
   PERFORM set_config('plan_cache_mode',mode,true);
   EXECUTE 'EXECUTE native_plan_test(''a'')' INTO result;
   IF result <> 2 THEN RAISE EXCEPTION 'native cached bag changed: %',mode; END IF;
   EXECUTE 'EXECUTE native_plan_test(''b'')' INTO result;
   IF result <> 1 THEN RAISE EXCEPTION 'native cached parameter changed: %',mode; END IF;
   EXECUTE 'EXECUTE native_plan_test(NULL)' INTO result;
   IF result <> 0 THEN RAISE EXCEPTION 'native cached NULL parameter changed: %',mode; END IF;
   EXECUTE 'EXPLAIN(VERBOSE, FORMAT JSON) EXECUTE native_plan_test(''a'')' INTO p;
   WITH RECURSIVE plans(n) AS (
     SELECT p->0->'Plan'
     UNION ALL
     SELECT c FROM plans CROSS JOIN LATERAL jsonb_array_elements(n->'Plans') c
   )
   SELECT EXISTS (
     SELECT 1 FROM plans
     WHERE n->>'Node Type' = 'Graph Expand'
       AND n->>'Graph Binding Model' = 'typed native access; full bag'
   ) INTO has_native;
   IF NOT has_native THEN
     RAISE EXCEPTION 'native cached route missing: %',p;
   END IF;
 END LOOP;
 ALTER TABLE ggc_native_plan.v ADD COLUMN extra text;
 INSERT INTO ggc_native_plan.e VALUES(4,'a','b');
 FOREACH mode IN ARRAY ARRAY['force_generic_plan','force_custom_plan'] LOOP
   PERFORM set_config('plan_cache_mode',mode,true);
   EXECUTE 'EXECUTE native_plan_test(''a'')' INTO result;
   IF result <> 3 THEN RAISE EXCEPTION 'native cached DDL/data invalidation changed: %',mode; END IF;
 END LOOP;
 DEALLOCATE native_plan_test;
 DROP SCHEMA ggc_native_plan CASCADE;
END $$;
RESET client_min_messages;

\c regression
DROP DATABASE graph_plan_db;
