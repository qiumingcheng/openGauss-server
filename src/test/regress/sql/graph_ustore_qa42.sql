--
-- graph_ustore_qa42: Full 42-case small-graph QA regression + 9 exact (batches, checks) counters
-- Ported 1:1 from PG19 qa/regression.sql and openGauss run_qa42.py onto Ustore + UBTree RCR & PCR.
--
CREATE DATABASE graph_ustore_qa42_db DBCOMPATIBILITY 'PG';
\c graph_ustore_qa42_db

SET enable_default_ustore_table = on;
SET enable_codegen = off;
SET client_min_messages = warning;

CREATE SCHEMA qa;
SET search_path = qa, pg_catalog;

SET work_mem = '4MB';
SET enable_graph_idp = on;
SET enable_graph_btree = on;
SET graph_btree_max_candidates = 8;

CREATE TABLE v(id bigint PRIMARY KEY, label text NOT NULL);
CREATE TABLE e(id bigint PRIMARY KEY, src bigint NOT NULL, dst bigint NOT NULL);
CREATE TABLE f(id bigint PRIMARY KEY, src bigint NOT NULL, dst bigint NOT NULL, label text);

CREATE TABLE probe(n int PRIMARY KEY, k bigint);
INSERT INTO probe VALUES (1,64),(2,56),(3,64),(4,999),(5,NULL);

CREATE TABLE receipt (
  seq serial PRIMARY KEY,
  idx_mode text NOT NULL,
  label text NOT NULL,
  rows bigint,
  unique_rows bigint,
  position int,
  key_only boolean,
  checks bigint,
  batches bigint,
  left_rewinds bigint,
  loops int,
  rescans bigint,
  mem text,
  actual_minus_expected bigint,
  expected_minus_actual bigint,
  UNIQUE (idx_mode, label)
);

CREATE FUNCTION auto_exec(q text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
  EXECUTE q;
END $$;

CREATE FUNCTION record_receipt(
  p_mode text, p_label text, p_rows bigint, p_uniq bigint, p_pos int,
  p_key_only boolean, p_checks bigint, p_batches bigint, p_rewinds bigint,
  p_loops int, p_rescans bigint, p_mem text, p_extra bigint, p_lost bigint
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
  INSERT INTO qa.receipt(
    idx_mode, label, rows, unique_rows, position, key_only, checks, batches,
    left_rewinds, loops, rescans, mem, actual_minus_expected, expected_minus_actual
  ) VALUES (
    p_mode, p_label, p_rows, p_uniq, p_pos, p_key_only, p_checks, p_batches,
    p_rewinds, p_loops, p_rescans, p_mem, p_extra, p_lost
  );
END $$;

CREATE FUNCTION test_rows(q text) RETURNS SETOF jsonb LANGUAGE plpgsql AS $$
DECLARE
  r record;
BEGIN
  FOR r IN EXECUTE q LOOP
    RETURN NEXT row_to_json(r)::jsonb;
  END LOOP;
END $$;

CREATE FUNCTION graph_sql(
  cols text DEFAULT 'd.id AS m',
  src text DEFAULT '1::bigint',
  dst text DEFAULT '67::bigint'
) RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT format($q$SELECT * FROM GRAPH_TABLE(g MATCH
    (a IS v WHERE a.id=%s)-[x IS e]->(b IS v)-[y IS e]->(c IS v)-[z IS e]->(d IS v)
    -[r IS f]->(h IS v)-[s IS f]->(i IS v)-[t IS f]->(j IS v WHERE j.id=%s)
    COLUMNS(%s)) gt$q$, src, dst, cols)
$$;

CREATE FUNCTION oracle(
  cols text DEFAULT 'd.id AS m',
  src bigint DEFAULT 1,
  dst bigint DEFAULT 67
) RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT format($q$SELECT %s FROM v a
    JOIN e x ON x.src=a.id JOIN v b ON b.id=x.dst
    JOIN e y ON y.src=b.id JOIN v c ON c.id=y.dst
    JOIN e z ON z.src=c.id JOIN v d ON d.id=z.dst
    JOIN f r ON r.src=d.id JOIN v h ON h.id=r.dst
    JOIN f s ON s.src=h.id JOIN v i ON i.id=s.dst
    JOIN f t ON t.src=i.id JOIN v j ON j.id=t.dst
    WHERE a.id=%L AND j.id=%L$q$, cols, src, dst)
$$;

CREATE FUNCTION check_case(
  mode_ text,
  name_ text,
  q text,
  ordinary text,
  expected bigint DEFAULT NULL,
  want text DEFAULT 'key',
  min_batches int DEFAULT 1,
  with_rescan bool DEFAULT false,
  cut int DEFAULT 3,
  uniq bigint DEFAULT NULL
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  p jsonb;
  n jsonb;
  total bigint;
  distincts bigint;
  extra bigint;
  lost bigint;
  meetpos int;
  is_compact bool;
  checked bigint;
  batches_ bigint;
  rewinds bigint;
  loops_ int;
  rescans_ bigint;
  v_search text;
  v_nodetype text;
  v_has_stage bool;
BEGIN
  EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF, BUFFERS OFF, FORMAT JSON) ' || q INTO p;
  WITH RECURSIVE nodes(node) AS (
    SELECT p->0->'Plan'
    UNION ALL
    SELECT child FROM nodes CROSS JOIN LATERAL jsonb_array_elements(node->'Plans') child
  )
  SELECT (
    SELECT node
    FROM nodes
    WHERE node->>'Node Type' = 'Graph Expand'
    ORDER BY (node ? 'Graph Meet Position') DESC
    LIMIT 1
  ) INTO n;

  WITH actual AS MATERIALIZED (SELECT qa.test_rows(q) AS item),
       expected_ AS MATERIALIZED (SELECT qa.test_rows(ordinary) AS item)
  SELECT (SELECT count(*) FROM actual),
         (SELECT count(DISTINCT item) FROM actual),
         (SELECT count(*) FROM (SELECT item FROM actual EXCEPT ALL SELECT item FROM expected_) x),
         (SELECT count(*) FROM (SELECT item FROM expected_ EXCEPT ALL SELECT item FROM actual) y)
  INTO total, distincts, extra, lost;

  meetpos    := (n->>'Graph Meet Position')::int;
  is_compact := coalesce((n->>'Graph Meet Key Only')::bool, false);
  checked    := (n->>'Graph Meet Vertex Checks')::bigint;
  batches_   := (n->>'Graph Meet Batches')::bigint;
  rewinds    := (n->>'Graph Left Rescans')::bigint;
  loops_     := (n->>'Actual Loops')::int;
  rescans_   := (n->>'Graph Rescans')::bigint;
  v_search   := n->>'Graph Search';
  v_nodetype := n->>'Node Type';
  v_has_stage := coalesce(n ? 'Graph Stage Model', false);

  IF extra <> 0 OR lost <> 0
     OR (expected IS NOT NULL AND expected <> total)
     OR (uniq IS NOT NULL AND uniq <> distincts) THEN
    RAISE EXCEPTION '[%] bag mismatch % rows % expected % unique % expected % extra % lost %',
      mode_, name_, total, expected, distincts, uniq, extra, lost;
  END IF;

  IF want IN ('key', 'full') AND (
       n IS NULL
       OR v_search IS DISTINCT FROM 'IDP'
       OR v_nodetype IS DISTINCT FROM 'Graph Expand'
       OR NOT v_has_stage
       OR meetpos IS DISTINCT FROM cut
       OR coalesce(batches_, 0) < min_batches
     ) THEN
    RAISE EXCEPTION '[%] missing meet for % cut=% batches=% node=%',
      mode_, name_, meetpos, batches_, n;
  END IF;

  IF (want = 'key' AND (NOT is_compact OR checked IS NULL OR (total > 0 AND checked <= 0)))
     OR (want IN ('full', 'no_key', 'rel') AND is_compact) THEN
    RAISE EXCEPTION '[%] unexpected branch % want % compact % checks %',
      mode_, name_, want, is_compact, checked;
  END IF;

  IF want = 'rel' AND n IS NOT NULL THEN
    RAISE EXCEPTION '[%] relational control chose graph on %', mode_, name_;
  END IF;

  IF min_batches > 1 AND NOT with_rescan AND rewinds IS DISTINCT FROM batches_ - 1 THEN
    RAISE EXCEPTION '[%] batch rewind mismatch % left % batches %',
      mode_, name_, rewinds, batches_;
  END IF;

  IF with_rescan AND (coalesce(loops_, 0) < 2 OR coalesce(rescans_, 0) < 1) THEN
    RAISE EXCEPTION '[%] no physical rescan % loops % right rescans %',
      mode_, name_, loops_, rescans_;
  END IF;

  PERFORM qa.record_receipt(
    mode_, name_, total, distincts, meetpos, is_compact, checked, batches_,
    rewinds, loops_, rescans_, current_setting('work_mem'), extra, lost
  );
END $$;

CREATE FUNCTION load_fixture() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  TRUNCATE qa.v, qa.e, qa.f;
  INSERT INTO qa.v SELECT i, 'n' || i FROM generate_series(1, 320) i;
  INSERT INTO qa.e
    SELECT (v.id - 1) * 8 + u.n, v.id, 1 + (v.id - 1 + u.d) % 320
    FROM qa.v CROSS JOIN (VALUES (1,1),(1,2),(2,3),(3,4),(5,5),(8,6),(13,7),(21,8)) AS u(d, n);
  INSERT INTO qa.e VALUES (5001, 1, 22);
  INSERT INTO qa.f
    SELECT (v.id - 1) * 100 + n, v.id, 1 + v.id % 320, 'r' || v.id || '-' || n
    FROM qa.v
    CROSS JOIN LATERAL generate_series(
      1, CASE WHEN v.id = 64 THEN 77 WHEN v.id IN (65, 66) THEN 8 ELSE 12 END
    ) n;
  INSERT INTO qa.f VALUES (40001, 56, 65, 'extra'), (40002, 300, 65, 'unmatched');
  DELETE FROM qa.v WHERE id = 64;
END $$;

-- ============================================================================
-- PASS 1: UBTree RCR (default on Ustore)
-- ============================================================================
SELECT load_fixture();
CREATE INDEX e_src ON e USING ubtree (src) INCLUDE (dst, id) WITH (index_type = rcr);
CREATE INDEX e_dst ON e USING ubtree (dst) INCLUDE (src, id) WITH (index_type = rcr);
CREATE INDEX f_src ON f USING ubtree (src) INCLUDE (dst, id) WITH (index_type = rcr);
CREATE INDEX f_dst ON f USING ubtree (dst) INCLUDE (src, id) WITH (index_type = rcr);

CREATE PROPERTY GRAPH g VERTEX TABLES(v KEY(id)) EDGE TABLES(
  e KEY(id) SOURCE KEY(src) REFERENCES v(id) DESTINATION KEY(dst) REFERENCES v(id),
  f KEY(id) SOURCE KEY(src) REFERENCES v(id) DESTINATION KEY(dst) REFERENCES v(id)
);

ANALYZE v;
ANALYZE e;
ANALYZE f;
ANALYZE probe;

-- Confirm Ustore tables and UBTree RCR indexes
SELECT c.relname, am.amname, c.reloptions
FROM pg_class c
JOIN pg_namespace ns ON ns.oid = c.relnamespace
LEFT JOIN pg_am am ON am.oid = c.relam
WHERE ns.nspname = 'qa'
  AND c.relname IN ('v', 'e', 'f', 'e_src', 'e_dst', 'f_src', 'f_dst')
ORDER BY c.relname;

-- Cases 1-5 (RCR)
SELECT check_case('rcr', 'missing at creation', graph_sql(), oracle(), 320, uniq => 1);
INSERT INTO v VALUES (64, 'n64');
SELECT check_case('rcr', 'restored', graph_sql(), oracle(), 10176, uniq => 2);
SELECT check_case('rcr', 'btree hint', '/*+ GraphRoute(btree) */ ' || graph_sql(), oracle(), 10176);
SELECT check_case('rcr', 'relational control', '/*+ GraphRoute(relational) */ ' || graph_sql(), oracle(), 10176, 'rel');
SELECT check_case('rcr', 'computed middle',
  'SELECT m AS identity_key, m*3+1 AS calc FROM (' || graph_sql() || ') z',
  'SELECT m AS identity_key, m*3+1 AS calc FROM (' || oracle() || ') z', 10176, 'any');

-- Cases 6-13 (RCR)
DO $$
DECLARE
  c text := 'a.id AS start_id, b.id AS b, c.id AS c, d.id AS m, h.id AS h, i.id AS i, j.id AS end_id, x.id AS x, y.id AS y, z.id AS z, r.id AS r, s.id AS s, t.id AS t, z.src AS z_src, r.dst AS r_dst';
BEGIN
  PERFORM check_case('rcr', 'all keys', graph_sql(c), oracle(c), 10176, 'full', uniq => 10176);
  c := 'd.id AS m, r.id AS edge_id, s.id AS s, t.id AS t';
  PERFORM check_case('rcr', 'middle with suffix', graph_sql(c), oracle(c), 10176, 'full', uniq => 4992);
  c := 'd.id AS m, d.label AS point_label, r.label AS edge_label';
  PERFORM check_case('rcr', 'vertex and edge properties', graph_sql(c), oracle(c), 10176, 'no_key');
  PERFORM check_case('rcr', 'filter middle', replace(graph_sql(), '(d IS v)', '(d IS v WHERE d.id<60::bigint)'),
                     oracle() || ' AND d.id<60', 320, 'any', uniq => 1);
  PERFORM check_case('rcr', 'filter suffix', replace(graph_sql(), '[r IS f]', '[r IS f WHERE r.id=40001::bigint]'),
                     oracle() || ' AND r.id=40001', 320, 'any', uniq => 1);
  PERFORM check_case('rcr', 'project left of meet', graph_sql('c.id AS m'), oracle('c.id AS m'), 10176, 'no_key');
  PERFORM check_case('rcr', 'nothing joins', graph_sql(dst => '250::bigint'), oracle(dst => 250), 0, 'any');
  PERFORM check_case('rcr', 'absent endpoint', graph_sql(dst => '777::bigint'), oracle(dst => 777), 0, 'any', 0);
END $$;

-- Cases 14-21 (RCR): Prepared plans, 64kB multi-batching, DELETE/ROLLBACK
DO $$
BEGIN
  EXECUTE 'PREPARE mid AS ' || graph_sql();
  EXECUTE 'PREPARE full_mid AS ' || graph_sql('d.id AS m,r.id AS r,s.id AS s,t.id AS t');
  EXECUTE 'PREPARE pair(bigint,bigint) AS ' || graph_sql(src => '$1', dst => '$2');
END $$;

SELECT check_case('rcr', 'cached full budget', 'EXECUTE mid', oracle(), 10176);
SELECT check_case('rcr', 'suffix full budget', 'EXECUTE full_mid',
  oracle('d.id AS m,r.id AS r,s.id AS s,t.id AS t'), 10176, 'full');
SET work_mem = '64kB';
SELECT check_case('rcr', 'cached key many batches', 'EXECUTE mid', oracle(), 10176, 'key', 2, uniq => 2);
SELECT check_case('rcr', 'cached suffix many batches', 'EXECUTE full_mid',
  oracle('d.id AS m,r.id AS r,s.id AS s,t.id AS t'), 10176, 'full', 2, uniq => 4992);

BEGIN;
DELETE FROM v WHERE id = 64;
SELECT check_case('rcr', 'cached after delete', 'EXECUTE mid', oracle(), 320, uniq => 1);
SELECT check_case('rcr', 'suffix after delete', 'EXECUTE full_mid',
  oracle('d.id AS m,r.id AS r,s.id AS s,t.id AS t'), 320, 'full');
DELETE FROM v WHERE id = 56;
SELECT check_case('rcr', 'all meet keys absent', 'EXECUTE mid', oracle(), 0, 'key', 0, uniq => 0);
ROLLBACK;
SELECT check_case('rcr', 'rollback and batches', 'EXECUTE mid', oracle(), 10176, 'key', 2);

-- Cases 22-27 (RCR): Exact 64 KiB boundary, hash collision, signed/wide keys
BEGIN;
SET LOCAL work_mem = '64kB';
DELETE FROM f WHERE dst IN (65, 66, 67);
INSERT INTO f VALUES (90001, 65, 66, 'u'), (90002, 66, 67, 'v');
INSERT INTO f SELECT 100000 + n, 64, 65, 'r' || n FROM generate_series(1, 2730) n;
SELECT check_case('rcr', 'exact 2730 candidates', 'EXECUTE mid', oracle(), 5460, 'key', 1, uniq => 1);
INSERT INTO f VALUES (102731, 64, 65, 'next');
SELECT check_case('rcr', 'one candidate over', 'EXECUTE mid', oracle(), 5462, 'key', 2, uniq => 1);
DELETE FROM f WHERE dst = 65 AND id > 100003;
INSERT INTO f VALUES (110001, 56, 65, 'a'), (110002, 56, 65, 'b');
SELECT check_case('rcr', 'collision 56 and 64', 'EXECUTE mid', oracle(), 16, 'key', 1, uniq => 2);
SELECT check_case('rcr', 'collision full output', 'EXECUTE full_mid',
  oracle('d.id AS m,r.id AS r,s.id AS s,t.id AS t'), 16, 'full', 1, uniq => 5);
DELETE FROM v WHERE id = 64;
SELECT check_case('rcr', 'collision with ghost', 'EXECUTE mid', oracle(), 10, 'key', 1, uniq => 1);
DELETE FROM f WHERE dst = 65;
INSERT INTO v VALUES (-1, 'minus'), (0, 'zero'), (281474976710656, 'wide');
INSERT INTO e VALUES (80001, 43, -1), (80002, 43, 0), (80003, 43, 281474976710656);
INSERT INTO f VALUES (120001, -1, 65, 'minus'), (120002, 0, 65, 'zero'), (120003, 281474976710656, 65, 'wide');
SELECT check_case('rcr', 'signed and wide keys', 'EXECUTE mid', oracle(), 6, 'key', 1, uniq => 3);
ROLLBACK;

-- Cases 28-29 (RCR): Interior absent vertices
SET work_mem = '4MB';
BEGIN;
DELETE FROM v WHERE id = 43;
SELECT check_case('rcr', 'left interior absent', 'EXECUTE mid', oracle(), 192);
ROLLBACK;
BEGIN;
DELETE FROM v WHERE id = 65;
SELECT check_case('rcr', 'right interior absent', 'EXECUTE mid', oracle(), 0, 'key', 0);
ROLLBACK;

-- Cases 30-34 (RCR): Repeatable Read snapshot isolation via autonomous transaction commit
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT check_case('rcr', 'snapshot established', 'EXECUTE mid', oracle(), 10176);
SELECT auto_exec('DELETE FROM qa.v WHERE id = 64');
SELECT check_case('rcr', 'old snapshot after committed delete', 'EXECUTE mid', oracle(), 10176);
COMMIT;
SELECT check_case('rcr', 'next snapshot sees delete', 'EXECUTE mid', oracle(), 320);
SELECT auto_exec($s$INSERT INTO qa.v VALUES (64, 'new64')$s$);
SELECT check_case('rcr', 'next snapshot sees replacement', 'EXECUTE mid', oracle(), 10176);
SELECT check_case('rcr', 'replacement payload', graph_sql('d.id AS m,d.label AS name'),
  oracle('d.id AS m,d.label AS name'), 10176, 'no_key');

-- Cases 35-40 (RCR): Prepared plan_cache_mode custom vs generic
DO $$
DECLARE
  mode text;
  dest int;
  k int := 0;
BEGIN
  FOREACH mode IN ARRAY ARRAY['force_custom_plan', 'force_generic_plan'] LOOP
    PERFORM set_config('plan_cache_mode', mode, true);
    FOREACH dest IN ARRAY ARRAY[67, 250, 67] LOOP
      k := k + 1;
      PERFORM check_case('rcr', format('prepared %s-%s', mode, k), format('EXECUTE pair(1,%s)', dest),
        oracle(dst => dest), CASE dest WHEN 67 THEN 10176 ELSE 0 END,
        CASE WHEN mode = 'force_custom_plan' AND dest = 67 THEN 'key' ELSE 'any' END);
    END LOOP;
  END LOOP;
END $$;

-- Cases 41-42 (RCR): Physical rescans & rebatching via LEFT JOIN
SET enable_material = off;
SET enable_hashjoin = off;
SET enable_mergejoin = off;
DO $$
DECLARE
  q text;
  o text;
BEGIN
  q := '/*+ GraphRoute(btree) */ SELECT p.n, result.m FROM probe p LEFT JOIN (' || graph_sql() || ') result ON result.m=p.k';
  o := 'SELECT p.n, result.m FROM probe p LEFT JOIN (' || oracle() || ') result ON result.m=p.k';
  EXECUTE 'PREPARE rescans AS ' || q;
  PERFORM check_case('rcr', 'left join actual rescans', 'EXECUTE rescans', o, 20034, 'key', 1, true);
  PERFORM set_config('work_mem', '64kB', true);
  PERFORM check_case('rcr', 'rescan and rebatch', 'EXECUTE rescans', o, 20034, 'key', 2, true);
END $$;
RESET enable_material;
RESET enable_hashjoin;
RESET enable_mergejoin;
DEALLOCATE ALL;

-- ============================================================================
-- PASS 2: UBTree PCR (WITH (index_type = pcr))
-- ============================================================================
SET work_mem = '4MB';
SELECT load_fixture();
DROP INDEX e_src, e_dst, f_src, f_dst;
CREATE INDEX e_src ON e USING ubtree (src) INCLUDE (dst, id) WITH (index_type = pcr);
CREATE INDEX e_dst ON e USING ubtree (dst) INCLUDE (src, id) WITH (index_type = pcr);
CREATE INDEX f_src ON f USING ubtree (src) INCLUDE (dst, id) WITH (index_type = pcr);
CREATE INDEX f_dst ON f USING ubtree (dst) INCLUDE (src, id) WITH (index_type = pcr);

ANALYZE v;
ANALYZE e;
ANALYZE f;

-- Confirm UBTree PCR indexes
SELECT c.relname, am.amname, c.reloptions
FROM pg_class c
JOIN pg_namespace ns ON ns.oid = c.relnamespace
LEFT JOIN pg_am am ON am.oid = c.relam
WHERE ns.nspname = 'qa'
  AND c.relname IN ('e_src', 'e_dst', 'f_src', 'f_dst')
ORDER BY c.relname;

-- Cases 1-5 (PCR)
SELECT check_case('pcr', 'missing at creation', graph_sql(), oracle(), 320, uniq => 1);
INSERT INTO v VALUES (64, 'n64');
SELECT check_case('pcr', 'restored', graph_sql(), oracle(), 10176, uniq => 2);
SELECT check_case('pcr', 'btree hint', '/*+ GraphRoute(btree) */ ' || graph_sql(), oracle(), 10176);
SELECT check_case('pcr', 'relational control', '/*+ GraphRoute(relational) */ ' || graph_sql(), oracle(), 10176, 'rel');
SELECT check_case('pcr', 'computed middle',
  'SELECT m AS identity_key, m*3+1 AS calc FROM (' || graph_sql() || ') z',
  'SELECT m AS identity_key, m*3+1 AS calc FROM (' || oracle() || ') z', 10176, 'any');

-- Cases 6-13 (PCR)
DO $$
DECLARE
  c text := 'a.id AS start_id, b.id AS b, c.id AS c, d.id AS m, h.id AS h, i.id AS i, j.id AS end_id, x.id AS x, y.id AS y, z.id AS z, r.id AS r, s.id AS s, t.id AS t, z.src AS z_src, r.dst AS r_dst';
BEGIN
  PERFORM check_case('pcr', 'all keys', graph_sql(c), oracle(c), 10176, 'full', uniq => 10176);
  c := 'd.id AS m, r.id AS edge_id, s.id AS s, t.id AS t';
  PERFORM check_case('pcr', 'middle with suffix', graph_sql(c), oracle(c), 10176, 'full', uniq => 4992);
  c := 'd.id AS m, d.label AS point_label, r.label AS edge_label';
  PERFORM check_case('pcr', 'vertex and edge properties', graph_sql(c), oracle(c), 10176, 'no_key');
  PERFORM check_case('pcr', 'filter middle', replace(graph_sql(), '(d IS v)', '(d IS v WHERE d.id<60::bigint)'),
                     oracle() || ' AND d.id<60', 320, 'any', uniq => 1);
  PERFORM check_case('pcr', 'filter suffix', replace(graph_sql(), '[r IS f]', '[r IS f WHERE r.id=40001::bigint]'),
                     oracle() || ' AND r.id=40001', 320, 'any', uniq => 1);
  PERFORM check_case('pcr', 'project left of meet', graph_sql('c.id AS m'), oracle('c.id AS m'), 10176, 'no_key');
  PERFORM check_case('pcr', 'nothing joins', graph_sql(dst => '250::bigint'), oracle(dst => 250), 0, 'any');
  PERFORM check_case('pcr', 'absent endpoint', graph_sql(dst => '777::bigint'), oracle(dst => 777), 0, 'any', 0);
END $$;

-- Cases 14-21 (PCR)
DO $$
BEGIN
  EXECUTE 'PREPARE mid AS ' || graph_sql();
  EXECUTE 'PREPARE full_mid AS ' || graph_sql('d.id AS m,r.id AS r,s.id AS s,t.id AS t');
  EXECUTE 'PREPARE pair(bigint,bigint) AS ' || graph_sql(src => '$1', dst => '$2');
END $$;

SELECT check_case('pcr', 'cached full budget', 'EXECUTE mid', oracle(), 10176);
SELECT check_case('pcr', 'suffix full budget', 'EXECUTE full_mid',
  oracle('d.id AS m,r.id AS r,s.id AS s,t.id AS t'), 10176, 'full');
SET work_mem = '64kB';
SELECT check_case('pcr', 'cached key many batches', 'EXECUTE mid', oracle(), 10176, 'key', 2, uniq => 2);
SELECT check_case('pcr', 'cached suffix many batches', 'EXECUTE full_mid',
  oracle('d.id AS m,r.id AS r,s.id AS s,t.id AS t'), 10176, 'full', 2, uniq => 4992);

BEGIN;
DELETE FROM v WHERE id = 64;
SELECT check_case('pcr', 'cached after delete', 'EXECUTE mid', oracle(), 320, uniq => 1);
SELECT check_case('pcr', 'suffix after delete', 'EXECUTE full_mid',
  oracle('d.id AS m,r.id AS r,s.id AS s,t.id AS t'), 320, 'full');
DELETE FROM v WHERE id = 56;
SELECT check_case('pcr', 'all meet keys absent', 'EXECUTE mid', oracle(), 0, 'key', 0, uniq => 0);
ROLLBACK;
SELECT check_case('pcr', 'rollback and batches', 'EXECUTE mid', oracle(), 10176, 'key', 2);

-- Cases 22-27 (PCR)
BEGIN;
SET LOCAL work_mem = '64kB';
DELETE FROM f WHERE dst IN (65, 66, 67);
INSERT INTO f VALUES (90001, 65, 66, 'u'), (90002, 66, 67, 'v');
INSERT INTO f SELECT 100000 + n, 64, 65, 'r' || n FROM generate_series(1, 2730) n;
SELECT check_case('pcr', 'exact 2730 candidates', 'EXECUTE mid', oracle(), 5460, 'key', 1, uniq => 1);
INSERT INTO f VALUES (102731, 64, 65, 'next');
SELECT check_case('pcr', 'one candidate over', 'EXECUTE mid', oracle(), 5462, 'key', 2, uniq => 1);
DELETE FROM f WHERE dst = 65 AND id > 100003;
INSERT INTO f VALUES (110001, 56, 65, 'a'), (110002, 56, 65, 'b');
SELECT check_case('pcr', 'collision 56 and 64', 'EXECUTE mid', oracle(), 16, 'key', 1, uniq => 2);
SELECT check_case('pcr', 'collision full output', 'EXECUTE full_mid',
  oracle('d.id AS m,r.id AS r,s.id AS s,t.id AS t'), 16, 'full', 1, uniq => 5);
DELETE FROM v WHERE id = 64;
SELECT check_case('pcr', 'collision with ghost', 'EXECUTE mid', oracle(), 10, 'key', 1, uniq => 1);
DELETE FROM f WHERE dst = 65;
INSERT INTO v VALUES (-1, 'minus'), (0, 'zero'), (281474976710656, 'wide');
INSERT INTO e VALUES (80001, 43, -1), (80002, 43, 0), (80003, 43, 281474976710656);
INSERT INTO f VALUES (120001, -1, 65, 'minus'), (120002, 0, 65, 'zero'), (120003, 281474976710656, 65, 'wide');
SELECT check_case('pcr', 'signed and wide keys', 'EXECUTE mid', oracle(), 6, 'key', 1, uniq => 3);
ROLLBACK;

-- Cases 28-29 (PCR)
SET work_mem = '4MB';
BEGIN;
DELETE FROM v WHERE id = 43;
SELECT check_case('pcr', 'left interior absent', 'EXECUTE mid', oracle(), 192);
ROLLBACK;
BEGIN;
DELETE FROM v WHERE id = 65;
SELECT check_case('pcr', 'right interior absent', 'EXECUTE mid', oracle(), 0, 'key', 0);
ROLLBACK;

-- Cases 30-34 (PCR)
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT check_case('pcr', 'snapshot established', 'EXECUTE mid', oracle(), 10176);
SELECT auto_exec('DELETE FROM qa.v WHERE id = 64');
SELECT check_case('pcr', 'old snapshot after committed delete', 'EXECUTE mid', oracle(), 10176);
COMMIT;
SELECT check_case('pcr', 'next snapshot sees delete', 'EXECUTE mid', oracle(), 320);
SELECT auto_exec($s$INSERT INTO qa.v VALUES (64, 'new64')$s$);
SELECT check_case('pcr', 'next snapshot sees replacement', 'EXECUTE mid', oracle(), 10176);
SELECT check_case('pcr', 'replacement payload', graph_sql('d.id AS m,d.label AS name'),
  oracle('d.id AS m,d.label AS name'), 10176, 'no_key');

-- Cases 35-40 (PCR)
DO $$
DECLARE
  mode text;
  dest int;
  k int := 0;
BEGIN
  FOREACH mode IN ARRAY ARRAY['force_custom_plan', 'force_generic_plan'] LOOP
    PERFORM set_config('plan_cache_mode', mode, true);
    FOREACH dest IN ARRAY ARRAY[67, 250, 67] LOOP
      k := k + 1;
      PERFORM check_case('pcr', format('prepared %s-%s', mode, k), format('EXECUTE pair(1,%s)', dest),
        oracle(dst => dest), CASE dest WHEN 67 THEN 10176 ELSE 0 END,
        CASE WHEN mode = 'force_custom_plan' AND dest = 67 THEN 'key' ELSE 'any' END);
    END LOOP;
  END LOOP;
END $$;

-- Cases 41-42 (PCR)
SET enable_material = off;
SET enable_hashjoin = off;
SET enable_mergejoin = off;
DO $$
DECLARE
  q text;
  o text;
BEGIN
  q := '/*+ GraphRoute(btree) */ SELECT p.n, result.m FROM probe p LEFT JOIN (' || graph_sql() || ') result ON result.m=p.k';
  o := 'SELECT p.n, result.m FROM probe p LEFT JOIN (' || oracle() || ') result ON result.m=p.k';
  EXECUTE 'PREPARE rescans AS ' || q;
  PERFORM check_case('pcr', 'left join actual rescans', 'EXECUTE rescans', o, 20034, 'key', 1, true);
  PERFORM set_config('work_mem', '64kB', true);
  PERFORM check_case('pcr', 'rescan and rebatch', 'EXECUTE rescans', o, 20034, 'key', 2, true);
END $$;
RESET enable_material;
RESET enable_hashjoin;
RESET enable_mergejoin;
DEALLOCATE ALL;

-- ============================================================================
-- FINAL VERIFICATION: 42 cases x 2 modes + 9 exact (batches, checks) counters + RCR == PCR parity
-- ============================================================================
DO $$
DECLARE
  m text;
  cnt int;
  bad text;
  diff_cnt int;
BEGIN
  FOREACH m IN ARRAY ARRAY['rcr', 'pcr'] LOOP
    SELECT count(*) INTO cnt FROM qa.receipt WHERE idx_mode = m;
    IF cnt <> 42 THEN
      RAISE EXCEPTION '[%] missing receipts: got % expected 42', m, cnt;
    END IF;

    WITH expected(label, batch_count, check_count) AS (VALUES
      ('missing at creation', 1, 2),
      ('restored', 1, 2),
      ('nothing joins', 1, 0),
      ('absent endpoint', 0, 0),
      ('exact 2730 candidates', 1, 1),
      ('one candidate over', 2, 2),
      ('collision 56 and 64', 1, 2),
      ('collision with ghost', 1, 2),
      ('signed and wide keys', 1, 3)
    )
    SELECT string_agg(format('%s expected (%s,%s) got (%s,%s)',
                             e.label, e.batch_count, e.check_count, r.batches, r.checks), '; ')
    INTO bad
    FROM expected e
    LEFT JOIN qa.receipt r ON r.idx_mode = m AND r.label = e.label
    WHERE (e.batch_count, e.check_count) IS DISTINCT FROM (r.batches, r.checks);

    IF bad IS NOT NULL THEN
      RAISE EXCEPTION '[%] unexpected key verification counters: %', m, bad;
    END IF;
  END LOOP;

  SELECT count(*) INTO diff_cnt
  FROM qa.receipt r
  FULL OUTER JOIN qa.receipt p ON r.label = p.label AND r.idx_mode = 'rcr' AND p.idx_mode = 'pcr'
  WHERE (r.idx_mode = 'rcr' OR p.idx_mode = 'pcr')
    AND (r.label IS NULL OR p.label IS NULL
         OR r.rows IS DISTINCT FROM p.rows
         OR r.unique_rows IS DISTINCT FROM p.unique_rows
         OR r.position IS DISTINCT FROM p.position
         OR r.key_only IS DISTINCT FROM p.key_only
         OR r.checks IS DISTINCT FROM p.checks
         OR r.batches IS DISTINCT FROM p.batches
         OR r.left_rewinds IS DISTINCT FROM p.left_rewinds
         OR r.loops IS DISTINCT FROM p.loops
         OR r.rescans IS DISTINCT FROM p.rescans);
  IF diff_cnt <> 0 THEN
    RAISE EXCEPTION 'RCR vs PCR receipt parity mismatch: % cases differ', diff_cnt;
  END IF;
END $$;

-- Deterministic summary output
SELECT idx_mode, count(*) AS cases,
       sum(actual_minus_expected) AS total_extra,
       sum(expected_minus_actual) AS total_lost
FROM qa.receipt
GROUP BY idx_mode
ORDER BY idx_mode;

SELECT r.label, r.rows, r.unique_rows, r.position, r.key_only,
       r.batches, r.checks, r.left_rewinds, r.loops, r.rescans,
       (r.rows = p.rows AND r.batches IS NOT DISTINCT FROM p.batches AND r.checks IS NOT DISTINCT FROM p.checks) AS rcr_pcr_match
FROM qa.receipt r
JOIN qa.receipt p ON p.label = r.label AND p.idx_mode = 'pcr'
WHERE r.idx_mode = 'rcr'
ORDER BY r.seq;

\c regression
DROP DATABASE graph_ustore_qa42_db;
