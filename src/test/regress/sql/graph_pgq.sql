\set ECHO none
CREATE DATABASE graph_pgq_db DBCOMPATIBILITY 'PG';
\c graph_pgq_db
SET enable_default_ustore_table = on;
CREATE EXTENSION test_graph_core;

SET client_min_messages=warning;
CREATE SCHEMA ggc_pgq;
SET search_path=ggc_pgq,public;
CREATE TABLE v(id bigint PRIMARY KEY);
CREATE TABLE e(id bigint PRIMARY KEY,src bigint NOT NULL,dst bigint NOT NULL,payload text);
INSERT INTO v VALUES(1),(2),(3);
INSERT INTO e VALUES(11,1,2,NULL),(12,1,2,'parallel'),(13,2,3,'end'),
 (14,1,99,'absent'),(15,99,3,'absent source');
CREATE INDEX e_out ON e(src);
CREATE INDEX e_out_pcr ON e(src) WITH (index_type=pcr);
CREATE PROPERTY GRAPH g VERTEX TABLES(v KEY(id)) EDGE TABLES(e KEY(id)
 SOURCE KEY(src) REFERENCES v(id) DESTINATION KEY(dst) REFERENCES v(id));
DO $$
DECLARE plan text; line text; n bigint; idx regclass;
BEGIN
 FOREACH idx IN ARRAY ARRAY['e_out'::regclass, 'e_out_pcr'::regclass] LOOP
  PERFORM test_graph_cbo_config('v','e',idx,'g'::regclass,
    (SELECT oid FROM pg_propgraph_element WHERE pgepgid='g'::regclass AND pgekind='e'),
    77,7,11,1,7070,2,1);
  SET LOCAL enable_nestloop=off;
  SET LOCAL enable_index_nestloop=off;
  SET LOCAL enable_hashjoin=off;
  SET LOCAL enable_mergejoin=off;
  plan := '';
  FOR line IN EXECUTE 'EXPLAIN /*+ GraphRoute(btree) */ SELECT * FROM GRAPH_TABLE(g
    MATCH (a IS v)-[x IS e]->(b IS v)-[y IS e]->(c IS v)
    COLUMNS(a.id AS a,x.id AS x,b.id AS b,y.id AS y,c.id AS c))'
  LOOP plan := plan || line; END LOOP;
  IF position('Graph Expand' in plan)=0 OR position('Graph Stage Model' in plan)=0 THEN
    RAISE EXCEPTION 'graph plan not selected for %: %', idx, plan;
  END IF;
  SELECT count(*) INTO n FROM (/*+ GraphRoute(btree) */ SELECT * FROM GRAPH_TABLE(g
    MATCH (a IS v)-[x IS e]->(b IS v)-[y IS e]->(c IS v)
    COLUMNS(a.id AS a,x.id AS x,b.id AS b,y.id AS y,c.id AS c))) q;
  IF n<>2 THEN RAISE EXCEPTION 'incorrect graph bag for %: %', idx, n; END IF;
 END LOOP;
 DELETE FROM v WHERE id=2;
 SELECT count(*) INTO n FROM (/*+ GraphRoute(btree) */ SELECT * FROM GRAPH_TABLE(g
   MATCH (a IS v)-[x IS e]->(b IS v)-[y IS e]->(c IS v)
   COLUMNS(a.id AS a,x.id AS x,b.id AS b,y.id AS y,c.id AS c))) q;
 IF n<>0 THEN RAISE EXCEPTION 'invisible vertex escaped: %',n; END IF;
END $$;
RESET search_path;
DROP SCHEMA ggc_pgq CASCADE;

\c regression
DROP DATABASE graph_pgq_db;
