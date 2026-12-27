--
-- graph_ustore_semantics29: 29 semantic graph cases (156 expected rows)
-- Ported 1:1 from 2026-12-26 semantics/{fixture.json,cases.json,pg/run.py}
-- Covers enable_graph_btree = on/off x UBTree RCR/PCR on Ustore.
--
CREATE DATABASE graph_ustore_semantics29_db DBCOMPATIBILITY 'PG';
\c graph_ustore_semantics29_db
SET enable_default_ustore_table = on;
SET enable_codegen = off;
SET client_min_messages = warning;

CREATE TABLE person(id bigint PRIMARY KEY, name text NOT NULL, active boolean NOT NULL);
INSERT INTO person VALUES
  (1, 'Ada', true),
  (2, 'Bo', true),
  (3, 'Cy', false),
  (4, 'Di', true),
  (5, 'Eve', true),
  (6, 'Flo', true),
  (7, 'Gus', true);

CREATE TABLE link(id bigint PRIMARY KEY, src bigint NOT NULL, dst bigint NOT NULL, weight float8 NOT NULL, active boolean NOT NULL);
INSERT INTO link VALUES
  (11, 1, 2, 4.0, true),
  (12, 1, 2, 1.0, true),
  (13, 1, 3, 2.0, true),
  (14, 2, 4, 6.0, false),
  (15, 3, 4, 5.0, false),
  (16, 2, 2, 1.0, true),
  (17, 2, 1, 1.0, true),
  (18, 2, 5, 0.0, true),
  (19, 5, 4, 1.0, true),
  (20, 4, 7, 1.0, true),
  (21, 7, 3, 2.0, true);
CREATE INDEX link_src_idx ON link USING ubtree (src) INCLUDE (dst, id) WITH (index_type = rcr);
CREATE INDEX link_dst_idx ON link USING ubtree (dst) INCLUDE (src, id) WITH (index_type = rcr);

CREATE TABLE alt(id bigint PRIMARY KEY, src bigint NOT NULL, dst bigint NOT NULL, weight float8 NOT NULL, active boolean NOT NULL);
INSERT INTO alt VALUES
  (31, 2, 3, 2.0, false),
  (32, 4, 7, 2.0, true),
  (33, 3, 2, 3.0, true);
CREATE INDEX alt_src_idx ON alt USING ubtree (src) INCLUDE (dst, id) WITH (index_type = rcr);
CREATE INDEX alt_dst_idx ON alt USING ubtree (dst) INCLUDE (src, id) WITH (index_type = rcr);

CREATE PROPERTY GRAPH g
  VERTEX TABLES (person KEY(id) PROPERTIES(id, name, active))
  EDGE TABLES (
    link KEY(id) SOURCE KEY(src) REFERENCES person(id) DESTINATION KEY(dst) REFERENCES person(id) PROPERTIES(id, weight, active),
    alt  KEY(id) SOURCE KEY(src) REFERENCES person(id) DESTINATION KEY(dst) REFERENCES person(id) PROPERTIES(id, weight, active)
  );
ANALYZE person;
ANALYZE link;
ANALYZE alt;

-- Verify Ustore tables and UBTree RCR indexes
SELECT c.relname, am.amname, c.reloptions
FROM pg_class c LEFT JOIN pg_am am ON am.oid = c.relam
WHERE c.relname IN ('person', 'link', 'alt', 'link_src_idx', 'link_dst_idx', 'alt_src_idx', 'alt_dst_idx')
ORDER BY c.relname;

CREATE TABLE sem_cases (
  ord int PRIMARY KEY,
  case_id text UNIQUE NOT NULL,
  api text NOT NULL,
  query_sql text NOT NULL,
  expected_rows int NOT NULL,
  expected_json jsonb NOT NULL
);

INSERT INTO sem_cases VALUES (1, 'parallel', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 2::bigint, 1, 1, ''paths'', ''trail'', ''out'', 1)', 2, '[{"s": 1, "t": 2, "h": 1, "v": [1, 2], "e": [11]}, {"s": 1, "t": 2, "h": 1, "v": [1, 2], "e": [12]}]'::jsonb);
INSERT INTO sem_cases VALUES (2, 'fixed_walk', 'GRAPH_TABLE', 'SELECT a AS s, d AS t, 3 AS h, ARRAY[a,b,c,d] AS v, ARRAY[i,j,k] AS e FROM GRAPH_TABLE(g MATCH (v0 IS person WHERE v0.id=1::bigint) -[e1 IS link]->(v1 IS person) -[e2 IS link]->(v2 IS person) -[e3 IS link]->(v3 IS person WHERE v3.id=2::bigint) COLUMNS(v0.id AS a, v1.id AS b, v2.id AS c, v3.id AS d, e1.id AS i, e2.id AS j, e3.id AS k)) AS gt', 6, '[{"s": 1, "t": 2, "h": 3, "v": [1, 2, 1, 2], "e": [11, 17, 11]}, {"s": 1, "t": 2, "h": 3, "v": [1, 2, 1, 2], "e": [11, 17, 12]}, {"s": 1, "t": 2, "h": 3, "v": [1, 2, 1, 2], "e": [12, 17, 11]}, {"s": 1, "t": 2, "h": 3, "v": [1, 2, 1, 2], "e": [12, 17, 12]}, {"s": 1, "t": 2, "h": 3, "v": [1, 2, 2, 2], "e": [11, 16, 16]}, {"s": 1, "t": 2, "h": 3, "v": [1, 2, 2, 2], "e": [12, 16, 16]}]'::jsonb);
INSERT INTO sem_cases VALUES (3, 'fixed_trail', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 2::bigint, 3, 3, ''paths'', ''trail'', ''out'', 1)', 2, '[{"s": 1, "t": 2, "h": 3, "v": [1, 2, 1, 2], "e": [11, 17, 12]}, {"s": 1, "t": 2, "h": 3, "v": [1, 2, 1, 2], "e": [12, 17, 11]}]'::jsonb);
INSERT INTO sem_cases VALUES (4, 'self_loop', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 2::bigint, 2::bigint, 1, 1, ''paths'', ''trail'', ''both'', 1)', 1, '[{"s": 2, "t": 2, "h": 1, "v": [2, 2], "e": [16]}]'::jsonb);
INSERT INTO sem_cases VALUES (5, 'loop_twice', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 2::bigint, 2::bigint, 2, 2, ''paths'', ''walk'', ''out'', 1)', 3, '[{"s": 2, "t": 2, "h": 2, "v": [2, 1, 2], "e": [17, 11]}, {"s": 2, "t": 2, "h": 2, "v": [2, 1, 2], "e": [17, 12]}, {"s": 2, "t": 2, "h": 2, "v": [2, 2, 2], "e": [16, 16]}]'::jsonb);
INSERT INTO sem_cases VALUES (6, 'cycle', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 1::bigint, 2, 2, ''paths'', ''trail'', ''out'', 1)', 2, '[{"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [11, 17]}, {"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [12, 17]}]'::jsonb);
INSERT INTO sem_cases VALUES (7, 'reverse', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 4::bigint, 1::bigint, 2, 2, ''paths'', ''trail'', ''in'', 1)', 3, '[{"s": 4, "t": 1, "h": 2, "v": [4, 2, 1], "e": [14, 11]}, {"s": 4, "t": 1, "h": 2, "v": [4, 2, 1], "e": [14, 12]}, {"s": 4, "t": 1, "h": 2, "v": [4, 3, 1], "e": [15, 13]}]'::jsonb);
INSERT INTO sem_cases VALUES (8, 'undirected', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 1::bigint, 2, 2, ''paths'', ''trail'', ''both'', 1)', 6, '[{"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [11, 12]}, {"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [11, 17]}, {"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [12, 11]}, {"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [12, 17]}, {"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [17, 11]}, {"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [17, 12]}]'::jsonb);
INSERT INTO sem_cases VALUES (9, 'zero', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 6::bigint, 6::bigint, 0, 0, ''paths'', ''trail'', ''out'', 1)', 1, '[{"s": 6, "t": 6, "h": 0, "v": [6], "e": []}]'::jsonb);
INSERT INTO sem_cases VALUES (10, 'zero_mismatch', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 2::bigint, 0, 0, ''paths'', ''trail'', ''out'', 1)', 0, '[]'::jsonb);
INSERT INTO sem_cases VALUES (11, 'variable', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, NULL::bigint, 1, 3, ''paths'', ''trail'', ''out'', 1)', 27, '[{"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [11, 17]}, {"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [12, 17]}, {"s": 1, "t": 1, "h": 3, "v": [1, 2, 2, 1], "e": [11, 16, 17]}, {"s": 1, "t": 1, "h": 3, "v": [1, 2, 2, 1], "e": [12, 16, 17]}, {"s": 1, "t": 2, "h": 1, "v": [1, 2], "e": [11]}, {"s": 1, "t": 2, "h": 1, "v": [1, 2], "e": [12]}, {"s": 1, "t": 2, "h": 2, "v": [1, 2, 2], "e": [11, 16]}, {"s": 1, "t": 2, "h": 2, "v": [1, 2, 2], "e": [12, 16]}, {"s": 1, "t": 2, "h": 3, "v": [1, 2, 1, 2], "e": [11, 17, 12]}, {"s": 1, "t": 2, "h": 3, "v": [1, 2, 1, 2], "e": [12, 17, 11]}, {"s": 1, "t": 3, "h": 1, "v": [1, 3], "e": [13]}, {"s": 1, "t": 3, "h": 3, "v": [1, 2, 1, 3], "e": [11, 17, 13]}, {"s": 1, "t": 3, "h": 3, "v": [1, 2, 1, 3], "e": [12, 17, 13]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [11, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [12, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 3, 4], "e": [13, 15]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 2, 4], "e": [11, 16, 14]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 2, 4], "e": [12, 16, 14]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [11, 18, 19]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [12, 18, 19]}, {"s": 1, "t": 5, "h": 2, "v": [1, 2, 5], "e": [11, 18]}, {"s": 1, "t": 5, "h": 2, "v": [1, 2, 5], "e": [12, 18]}, {"s": 1, "t": 5, "h": 3, "v": [1, 2, 2, 5], "e": [11, 16, 18]}, {"s": 1, "t": 5, "h": 3, "v": [1, 2, 2, 5], "e": [12, 16, 18]}, {"s": 1, "t": 7, "h": 3, "v": [1, 2, 4, 7], "e": [11, 14, 20]}, {"s": 1, "t": 7, "h": 3, "v": [1, 2, 4, 7], "e": [12, 14, 20]}, {"s": 1, "t": 7, "h": 3, "v": [1, 3, 4, 7], "e": [13, 15, 20]}]'::jsonb);
INSERT INTO sem_cases VALUES (12, 'acyclic', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, NULL::bigint, 1, 3, ''paths'', ''acyclic'', ''out'', 1)', 13, '[{"s": 1, "t": 2, "h": 1, "v": [1, 2], "e": [11]}, {"s": 1, "t": 2, "h": 1, "v": [1, 2], "e": [12]}, {"s": 1, "t": 3, "h": 1, "v": [1, 3], "e": [13]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [11, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [12, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 3, 4], "e": [13, 15]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [11, 18, 19]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [12, 18, 19]}, {"s": 1, "t": 5, "h": 2, "v": [1, 2, 5], "e": [11, 18]}, {"s": 1, "t": 5, "h": 2, "v": [1, 2, 5], "e": [12, 18]}, {"s": 1, "t": 7, "h": 3, "v": [1, 2, 4, 7], "e": [11, 14, 20]}, {"s": 1, "t": 7, "h": 3, "v": [1, 2, 4, 7], "e": [12, 14, 20]}, {"s": 1, "t": 7, "h": 3, "v": [1, 3, 4, 7], "e": [13, 15, 20]}]'::jsonb);
INSERT INTO sem_cases VALUES (13, 'simple', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, NULL::bigint, 1, 3, ''paths'', ''simple'', ''out'', 1)', 15, '[{"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [11, 17]}, {"s": 1, "t": 1, "h": 2, "v": [1, 2, 1], "e": [12, 17]}, {"s": 1, "t": 2, "h": 1, "v": [1, 2], "e": [11]}, {"s": 1, "t": 2, "h": 1, "v": [1, 2], "e": [12]}, {"s": 1, "t": 3, "h": 1, "v": [1, 3], "e": [13]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [11, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [12, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 3, 4], "e": [13, 15]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [11, 18, 19]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [12, 18, 19]}, {"s": 1, "t": 5, "h": 2, "v": [1, 2, 5], "e": [11, 18]}, {"s": 1, "t": 5, "h": 2, "v": [1, 2, 5], "e": [12, 18]}, {"s": 1, "t": 7, "h": 3, "v": [1, 2, 4, 7], "e": [11, 14, 20]}, {"s": 1, "t": 7, "h": 3, "v": [1, 2, 4, 7], "e": [12, 14, 20]}, {"s": 1, "t": 7, "h": 3, "v": [1, 3, 4, 7], "e": [13, 15, 20]}]'::jsonb);
INSERT INTO sem_cases VALUES (14, 'shortest', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 3::bigint, 7::bigint, 1, NULL::int, ''shortest'', ''trail'', ''out'', 1)', 1, '[{"s": 3, "t": 7, "h": 2, "v": [3, 4, 7], "e": [15, 20]}]'::jsonb);
INSERT INTO sem_cases VALUES (15, 'all_shortest', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 4::bigint, 1, NULL::int, ''all_shortest'', ''trail'', ''out'', 1)', 3, '[{"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [11, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [12, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 3, 4], "e": [13, 15]}]'::jsonb);
INSERT INTO sem_cases VALUES (16, 'none', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 6::bigint, 1, NULL::int, ''all_shortest'', ''trail'', ''out'', 1)', 0, '[]'::jsonb);
INSERT INTO sem_cases VALUES (17, 'positive_min', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 4::bigint, 3, 5, ''all_shortest'', ''trail'', ''out'', 1)', 4, '[{"s": 1, "t": 4, "h": 3, "v": [1, 2, 2, 4], "e": [11, 16, 14]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 2, 4], "e": [12, 16, 14]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [11, 18, 19]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [12, 18, 19]}]'::jsonb);
INSERT INTO sem_cases VALUES (18, 'k_shortest', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 4::bigint, 1, 5, ''shortest_k'', ''trail'', ''out'', 3)', 3, '[{"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [11, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [12, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 3, 4], "e": [13, 15]}]'::jsonb);
INSERT INTO sem_cases VALUES (19, 'groups', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 4::bigint, 1, 5, ''shortest_groups'', ''trail'', ''out'', 2)', 7, '[{"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [11, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [12, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 3, 4], "e": [13, 15]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 2, 4], "e": [11, 16, 14]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 2, 4], "e": [12, 16, 14]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [11, 18, 19]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [12, 18, 19]}]'::jsonb);
INSERT INTO sem_cases VALUES (20, 'reachable', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h FROM graph_paths(''g'', ''link'', 1::bigint, NULL::bigint, 0, NULL::int, ''reachable'', ''trail'', ''out'', 1)', 6, '[{"s": 1, "t": 1, "h": 0}, {"s": 1, "t": 2, "h": 1}, {"s": 1, "t": 3, "h": 1}, {"s": 1, "t": 4, "h": 2}, {"s": 1, "t": 5, "h": 2}, {"s": 1, "t": 7, "h": 3}]'::jsonb);
INSERT INTO sem_cases VALUES (21, 'edge_filter', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 4::bigint, 1, 5, ''all_shortest'', ''trail'', ''out'', 1, ''[{"element": "edge", "property": "active", "op": "=", "value": true}]''::jsonb)', 2, '[{"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [11, 18, 19]}, {"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [12, 18, 19]}]'::jsonb);
INSERT INTO sem_cases VALUES (22, 'vertex_filter', 'graph_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_paths(''g'', ''link'', 1::bigint, 4::bigint, 1, 5, ''all_shortest'', ''trail'', ''out'', 1, ''[{"element": "vertex", "property": "active", "op": "=", "value": true}]''::jsonb)', 2, '[{"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [11, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [12, 14]}]'::jsonb);
INSERT INTO sem_cases VALUES (23, 'properties', 'GRAPH_TABLE', 'SELECT s, t, eid, name, weight, active FROM GRAPH_TABLE(g MATCH (v0 IS person WHERE v0.id=1::bigint) -[e1 IS link]->(v1 IS person) COLUMNS(v0.id AS s, v1.id AS t, e1.id AS eid, v1.name AS name, e1.weight AS weight, v1.active AS active)) AS gt', 3, '[{"s": 1, "t": 2, "eid": 11, "name": "Bo", "weight": 4.0, "active": true}, {"s": 1, "t": 2, "eid": 12, "name": "Bo", "weight": 1.0, "active": true}, {"s": 1, "t": 3, "eid": 13, "name": "Cy", "weight": 2.0, "active": false}]'::jsonb);
INSERT INTO sem_cases VALUES (24, 'batch', 'graph_batch_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_batch_paths(''g'', ''link'', ARRAY[1,2,3]::bigint[], ARRAY[4,6,7]::bigint[], 1, 5, ''all_shortest'', ''trail'', ''out'', 1, NULL::jsonb)', 10, '[{"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [11, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 2, 4], "e": [12, 14]}, {"s": 1, "t": 4, "h": 2, "v": [1, 3, 4], "e": [13, 15]}, {"s": 1, "t": 7, "h": 3, "v": [1, 2, 4, 7], "e": [11, 14, 20]}, {"s": 1, "t": 7, "h": 3, "v": [1, 2, 4, 7], "e": [12, 14, 20]}, {"s": 1, "t": 7, "h": 3, "v": [1, 3, 4, 7], "e": [13, 15, 20]}, {"s": 2, "t": 4, "h": 1, "v": [2, 4], "e": [14]}, {"s": 2, "t": 7, "h": 2, "v": [2, 4, 7], "e": [14, 20]}, {"s": 3, "t": 4, "h": 1, "v": [3, 4], "e": [15]}, {"s": 3, "t": 7, "h": 2, "v": [3, 4, 7], "e": [15, 20]}]'::jsonb);
INSERT INTO sem_cases VALUES (25, 'counts', 'graph_paths + GROUP BY', 'SELECT end_vertex AS t, hops AS h, count(*) AS n FROM graph_paths(''g'', ''link'', 1::bigint, NULL::bigint, 1, 3, ''paths'', ''trail'', ''out'', 1) GROUP BY end_vertex, hops', 12, '[{"t": 1, "h": 2, "n": 2}, {"t": 1, "h": 3, "n": 2}, {"t": 2, "h": 1, "n": 2}, {"t": 2, "h": 2, "n": 2}, {"t": 2, "h": 3, "n": 2}, {"t": 3, "h": 1, "n": 1}, {"t": 3, "h": 3, "n": 2}, {"t": 4, "h": 2, "n": 3}, {"t": 4, "h": 3, "n": 4}, {"t": 5, "h": 2, "n": 2}, {"t": 5, "h": 3, "n": 2}, {"t": 7, "h": 3, "n": 3}]'::jsonb);
INSERT INTO sem_cases VALUES (26, 'two_types', 'graph_pattern_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_pattern_paths(''g'', ARRAY[''link'',''alt''], ''person'', 2::bigint, ''person'', 7::bigint, 2, 3, ''paths'', ''trail'', ''out'', 1)', 8, '[{"s": 2, "t": 7, "h": 2, "v": [2, 4, 7], "e": [14, 20]}, {"s": 2, "t": 7, "h": 2, "v": [2, 4, 7], "e": [14, 32]}, {"s": 2, "t": 7, "h": 3, "v": [2, 2, 4, 7], "e": [16, 14, 20]}, {"s": 2, "t": 7, "h": 3, "v": [2, 2, 4, 7], "e": [16, 14, 32]}, {"s": 2, "t": 7, "h": 3, "v": [2, 3, 4, 7], "e": [31, 15, 20]}, {"s": 2, "t": 7, "h": 3, "v": [2, 3, 4, 7], "e": [31, 15, 32]}, {"s": 2, "t": 7, "h": 3, "v": [2, 5, 4, 7], "e": [18, 19, 20]}, {"s": 2, "t": 7, "h": 3, "v": [2, 5, 4, 7], "e": [18, 19, 32]}]'::jsonb);
INSERT INTO sem_cases VALUES (27, 'sequence', 'graph_sequence_paths', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e FROM graph_sequence_paths(''g'', ARRAY[''link'',''alt''], ARRAY[''out'',''out''], ''person'', 1::bigint, NULL::text, NULL::bigint, 1, 2, ''paths'', ''trail'', 1, NULL::jsonb)', 7, '[{"s": 1, "t": 2, "h": 2, "v": [1, 3, 2], "e": [13, 33]}, {"s": 1, "t": 3, "h": 2, "v": [1, 2, 3], "e": [11, 31]}, {"s": 1, "t": 3, "h": 2, "v": [1, 2, 3], "e": [12, 31]}, {"s": 1, "t": 3, "h": 4, "v": [1, 3, 2, 2, 3], "e": [13, 33, 16, 31]}, {"s": 1, "t": 7, "h": 4, "v": [1, 2, 3, 4, 7], "e": [11, 31, 15, 32]}, {"s": 1, "t": 7, "h": 4, "v": [1, 2, 3, 4, 7], "e": [12, 31, 15, 32]}, {"s": 1, "t": 7, "h": 4, "v": [1, 3, 2, 4, 7], "e": [13, 33, 14, 32]}]'::jsonb);
INSERT INTO sem_cases VALUES (28, 'weighted', 'graph_weighted_path', 'SELECT start_vertex AS s, end_vertex AS t, hops AS h, vertex_ids AS v, edge_ids AS e, total_weight AS cost FROM graph_weighted_path(''g'', ''link'', 1::bigint, 4::bigint, ''weight'', ''out'', NULL::jsonb)', 1, '[{"s": 1, "t": 4, "h": 3, "v": [1, 2, 5, 4], "e": [12, 18, 19], "cost": 2.0}]'::jsonb);
INSERT INTO sem_cases VALUES (29, 'distinct_walk', 'GRAPH_TABLE', 'SELECT DISTINCT t FROM GRAPH_TABLE(g MATCH (v0 IS person WHERE v0.id=1::bigint) -[e1 IS link]->(v1 IS person) -[e2 IS link]->(v2 IS person) -[e3 IS link]->(v3 IS person) -[e4 IS link]->(v4 IS person) -[e5 IS link]->(v5 IS person) -[e6 IS link]->(v6 IS person) -[e7 IS link]->(v7 IS person) -[e8 IS link]->(v8 IS person) -[e9 IS link]->(v9 IS person) -[e10 IS link]->(v10 IS person) COLUMNS(v10.id AS t)) AS gt', 6, '[{"t": 1}, {"t": 2}, {"t": 3}, {"t": 4}, {"t": 5}, {"t": 7}]'::jsonb);

SELECT count(*) AS total_cases, sum(expected_rows) AS total_expected_rows FROM sem_cases;

CREATE TABLE sem_results (
  idx_mode text NOT NULL,
  btree_on boolean NOT NULL,
  ord int NOT NULL,
  case_id text NOT NULL,
  api text NOT NULL,
  actual_rows int NOT NULL,
  expected_rows int NOT NULL,
  extra_rows int NOT NULL,
  lost_rows int NOT NULL,
  PRIMARY KEY (idx_mode, btree_on, ord)
);

CREATE FUNCTION exec_rows_jsonb(q text) RETURNS SETOF jsonb LANGUAGE plpgsql AS $$
DECLARE
  r record;
BEGIN
  FOR r IN EXECUTE q LOOP
    RETURN NEXT row_to_json(r)::jsonb;
  END LOOP;
END $$;

CREATE FUNCTION run_semantics_matrix(p_idx_mode text, p_btree_on boolean) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  c record;
  v_total int;
  v_extra int;
  v_lost int;
  v_sample_extra text;
  v_sample_lost text;
BEGIN
  PERFORM set_config('enable_graph_btree', CASE WHEN p_btree_on THEN 'on' ELSE 'off' END, false);
  PERFORM set_config('enable_graph_idp', 'on', false);
  FOR c IN SELECT * FROM sem_cases ORDER BY ord LOOP
    WITH actual AS MATERIALIZED (
      SELECT exec_rows_jsonb(c.query_sql) AS item
    ),
    expected AS MATERIALIZED (
      SELECT elem AS item FROM jsonb_array_elements(c.expected_json) AS elem
    ),
    extra_bag AS (
      SELECT item FROM actual EXCEPT ALL SELECT item FROM expected
    ),
    lost_bag AS (
      SELECT item FROM expected EXCEPT ALL SELECT item FROM actual
    )
    SELECT (SELECT count(*) FROM actual),
           (SELECT count(*) FROM extra_bag),
           (SELECT count(*) FROM lost_bag),
           (SELECT string_agg(item::text, '; ') FROM (SELECT item FROM extra_bag LIMIT 3) e),
           (SELECT string_agg(item::text, '; ') FROM (SELECT item FROM lost_bag LIMIT 3) l)
    INTO v_total, v_extra, v_lost, v_sample_extra, v_sample_lost;

    IF v_total <> c.expected_rows OR v_extra <> 0 OR v_lost <> 0 THEN
      RAISE EXCEPTION 'semantics mismatch [idx=% btree=% case=%]: actual=% expected=% extra=% (%) lost=% (%)',
        p_idx_mode, p_btree_on, c.case_id, v_total, c.expected_rows, v_extra, v_sample_extra, v_lost, v_sample_lost;
    END IF;

    INSERT INTO sem_results VALUES (p_idx_mode, p_btree_on, c.ord, c.case_id, c.api, v_total, c.expected_rows, v_extra, v_lost);
  END LOOP;
END $$;

-- Pass 1 & 2: UBTree RCR with enable_graph_btree = on / off
SELECT run_semantics_matrix('rcr', true);
SELECT run_semantics_matrix('rcr', false);

-- Rebuild edge indexes as UBTree PCR and verify reloptions
DROP INDEX link_src_idx, link_dst_idx, alt_src_idx, alt_dst_idx;
CREATE INDEX link_src_idx ON link USING ubtree (src) INCLUDE (dst, id) WITH (index_type = pcr);
CREATE INDEX link_dst_idx ON link USING ubtree (dst) INCLUDE (src, id) WITH (index_type = pcr);
CREATE INDEX alt_src_idx  ON alt  USING ubtree (src) INCLUDE (dst, id) WITH (index_type = pcr);
CREATE INDEX alt_dst_idx  ON alt  USING ubtree (dst) INCLUDE (src, id) WITH (index_type = pcr);
ANALYZE link;
ANALYZE alt;

SELECT c.relname, am.amname, c.reloptions
FROM pg_class c LEFT JOIN pg_am am ON am.oid = c.relam
WHERE c.relname IN ('link_src_idx', 'link_dst_idx', 'alt_src_idx', 'alt_dst_idx')
ORDER BY c.relname;

-- Pass 3 & 4: UBTree PCR with enable_graph_btree = on / off
SELECT run_semantics_matrix('pcr', true);
SELECT run_semantics_matrix('pcr', false);

-- Deterministic summary across all 4 matrix passes (4 x 29 = 116 checks, 4 x 156 = 624 rows)
SELECT idx_mode, btree_on, count(*) AS cases_passed, sum(actual_rows) AS total_rows,
       sum(extra_rows) AS total_extra, sum(lost_rows) AS total_lost
FROM sem_results
GROUP BY idx_mode, btree_on
ORDER BY idx_mode, btree_on DESC;

SELECT ord, case_id, api, expected_rows,
       bool_and(actual_rows = expected_rows AND extra_rows = 0 AND lost_rows = 0) AS all_four_modes_exact
FROM sem_results
GROUP BY ord, case_id, api, expected_rows
ORDER BY ord;

-- Final hard assertion
DO $$
DECLARE
  v_bad int;
  v_cnt int;
  v_sum int;
BEGIN
  SELECT count(*), sum(actual_rows),
         count(*) FILTER (WHERE actual_rows <> expected_rows OR extra_rows <> 0 OR lost_rows <> 0)
  INTO v_cnt, v_sum, v_bad
  FROM sem_results;
  IF v_cnt <> 116 OR v_sum <> 624 OR v_bad <> 0 THEN
    RAISE EXCEPTION 'semantics29 summary failed: cnt=% sum=% bad=%', v_cnt, v_sum, v_bad;
  END IF;
END $$;

\c regression
DROP DATABASE graph_ustore_semantics29_db;

